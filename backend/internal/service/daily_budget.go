package service

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http/httptrace"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/aibudget"
	"github.com/Wei-Shaw/sub2api/internal/assistantwire"
	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"
)

type budgetMarker struct{}
type dailyAttempt struct {
	dispatched *atomic.Int32
	limitedKey *APIKey
}

func currentDailyAttempt(ctx context.Context) *dailyAttempt {
	if ctx != nil {
		if slot, _ := ctx.Value(budgetMarker{}).(*atomic.Pointer[dailyAttempt]); slot != nil {
			return slot.Load()
		}
	}
	return nil
}

func WithDailyBudget(ctx context.Context) context.Context {
	return context.WithValue(ctx, budgetMarker{}, new(atomic.Pointer[dailyAttempt]))
}
func HasDailyBudget(ctx context.Context) bool { return ctx != nil && ctx.Value(budgetMarker{}) != nil }

func dailyDispatch(ctx context.Context) *atomic.Int32 {
	if attempt := currentDailyAttempt(ctx); attempt != nil {
		return attempt.dispatched
	}
	return nil
}
func markDailyWS(ctx context.Context) {
	if flag := dailyDispatch(ctx); flag != nil && ctx.Err() == nil {
		flag.Add(1)
	}
}

// Only a definitive rejection before output can cancel an upstream WS
// write. Never undo a second outstanding write or recorded usage.
func rejectDailyWS(ctx context.Context) {
	if count := dailyDispatch(ctx); count != nil {
		count.CompareAndSwap(1, 0)
	}
}

// Keep ambiguous failures after a write for reconciliation. A rejected attempt
// cannot erase an earlier successful or ambiguous attempt during failover.
func TraceDailyAttempt(ctx context.Context) (context.Context, func(int)) {
	flag := dailyDispatch(ctx)
	if flag == nil {
		return ctx, nil
	}
	var wrote atomic.Bool
	trace := &httptrace.ClientTrace{WroteHeaders: func() { wrote.Store(true) }, WroteRequest: func(info httptrace.WroteRequestInfo) {
		if info.Err == nil {
			wrote.Store(true)
		}
	}}
	return httptrace.WithClientTrace(ctx, trace), func(status int) {
		if status >= 200 && status < 400 || status == 0 && wrote.Load() {
			flag.Add(1)
		}
	}
}

type DailyTurn struct {
	Ticket *aibudget.Ticket
	Stop   func()
}

func (s *APIKeyService) FreshBudgetKey(ctx context.Context, k *APIKey) (*APIKey, error) {
	if k == nil || k.User == nil {
		return nil, ErrAPIKeyNotFound
	}
	fresh, err := s.lookupAPIKeyForAuth(ctx, k.Key)
	if err != nil {
		return nil, err
	}
	if fresh == nil || fresh.User == nil || fresh.ID != k.ID || fresh.User.ID != k.User.ID || fresh.User.Source != YunMoStarSource || fresh.User.SourceID != k.User.SourceID || fresh.Status != StatusActive || !fresh.User.IsActive() || fresh.IsExpired() {
		return nil, ErrAPIKeyNotFound
	}
	fresh.Key = k.Key
	return fresh, nil
}

type DailyPricing interface {
	DailyModelPriced(context.Context, *APIKey, string) bool
}

func (k *APIKey) ReserveDaily(ctx context.Context, model string, estimate func() (float64, bool)) (func(), error) {
	return k.ReserveDailyWithPricing(ctx, model, estimate, nil)
}
func (k *APIKey) ReserveDailyWithPricing(ctx context.Context, model string, estimate func() (float64, bool), pricing DailyPricing) (func(), error) {
	uid, err := strconv.ParseInt(k.User.SourceID, 10, 64)
	if err != nil || uid < 1 {
		return nil, aibudget.ErrDisabled
	}
	client := "unknown"
	for _, tag := range k.Tags {
		if strings.HasPrefix(tag, "client:") {
			switch v := strings.TrimPrefix(tag, "client:"); v {
			case "claude", "claude_code", "codex", "gemini", "deepseek":
				client = v
			}
			break
		}
	}
	if k.Source == YunMoStarSource {
		var owner int64
		var history string
		e := k.Budget.DB.QueryRowContext(ctx, "SELECT uid,client FROM yms_budget_clients WHERE external_id=$1", k.SourceID).Scan(&owner, &history)
		if e == nil {
			if owner != uid {
				slog.Error("relay owner mismatch", "key_id", k.ID)
				return nil, ErrBillingServiceUnavailable
			}
			client = history
		} else if !errors.Is(e, sql.ErrNoRows) {
			return nil, ErrBillingServiceUnavailable
		}
	}
	if call := assistantwire.From(ctx); call != nil && call.Employee != 0 {
		if call.Employee != uid || call.Route.KeyID != k.ID {
			return nil, aibudget.ErrDisabled
		}
		client = "project_assistant"
	}
	store := *k.Budget
	if pricing != nil {
		base := store.Priced
		store.Priced = func(m string) bool { return base != nil && base(m) || pricing.DailyModelPriced(ctx, k, m) }
	}
	t, err := store.AdmitEstimated(ctx, uid, k.ID, client, model, estimate)
	if err != nil {
		if st, _, _ := DailyError(err); st == 0 {
			slog.Error("daily admission unavailable", "error", err)
			return nil, ErrBillingServiceUnavailable
		}
		return nil, err
	}
	t.Dispatched = new(atomic.Int32)
	if slot, _ := ctx.Value(budgetMarker{}).(*atomic.Pointer[dailyAttempt]); slot != nil {
		attempt := &dailyAttempt{dispatched: t.Dispatched}
		if t.Held {
			key := *k
			key.Ticket = t
			attempt.limitedKey = &key
		}
		slot.Store(attempt)
	}
	k.Ticket = t
	stop := store.Renew(t)
	return sync.OnceFunc(func() {
		stop()
		if t.Dispatched.Load() > 0 {
			return
		}
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		if err := store.Release(cleanup, t); err != nil {
			slog.Error("daily release failed", "ticket", t.ID, "error", err)
		}
	}), nil
}
func DailyError(err error) (int, string, int) {
	switch {
	case errors.Is(err, aibudget.ErrBusy):
		return 429, "user_daily_budget_busy", 5
	case errors.Is(err, aibudget.ErrExceeded):
		return 429, "user_daily_budget_exceeded", aibudget.ResetSeconds()
	case errors.Is(err, aibudget.ErrDisabled):
		return 403, "user_daily_budget_paused", 0
	case errors.Is(err, aibudget.ErrReview):
		return 503, "user_daily_budget_review_required", 0
	case errors.Is(err, aibudget.ErrPrice):
		return 503, "budget_price_unavailable", 0
	case errors.Is(err, ErrBillingServiceUnavailable):
		return 503, "billing_service_error", 0
	}
	return 0, "", 0
}
func makeCharge(k *APIKey, l *UsageLog) *aibudget.Charge {
	if k.Ticket == nil {
		return nil
	}
	if k.Ticket.Dispatched != nil {
		k.Ticket.Dispatched.Add(1)
	}
	c := &aibudget.Charge{Ticket: *k.Ticket, USD: strconv.FormatFloat(l.ActualCost, 'f', 10, 64), Model: l.Model, Input: l.InputTokens, Read: l.CacheReadTokens, Write: l.CacheCreationTokens, Output: l.OutputTokens}
	if l.UpstreamModel != nil {
		c.Upstream = *l.UpstreamModel
	}
	c.Model = firstNonEmpty(k.Ticket.Requested, l.RequestedModel, l.Model)
	return c
}
func persistDaily(ctx context.Context, s *aibudget.Store, c *UsageBillingCommand) error {
	b, err := json.Marshal(c)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	// Serialize publishing a liability with policy changes and limited admission.
	_, err = s.DB.ExecContext(ctx, `INSERT INTO yms_budget_pending(id,command)
 SELECT $1,$2 FROM pg_advisory_xact_lock_shared(hashtextextended('ym-budget:'||$3::text,0))
 ON CONFLICT DO NOTHING`, c.Daily.ID, string(b), strconv.FormatInt(c.Daily.UID, 10))
	return err
}
func clearDaily(ctx context.Context, s *aibudget.Store, id string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	if _, err := s.DB.ExecContext(ctx, "DELETE FROM yms_budget_pending WHERE id=$1", id); err != nil {
		slog.Warn("daily cleanup", "error", err)
	}
}
func runBudgetRecovery(s *aibudget.Store, bills UsageBillingRepository) {
	tick := time.NewTicker(time.Minute)
	defer tick.Stop()
	for range tick.C {
		ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
		if err := recoverDaily(ctx, s, bills); err != nil {
			slog.Error("daily recovery", "error", err)
		}
		cancel()
	}
}
func recoverDaily(ctx context.Context, s *aibudget.Store, bills UsageBillingRepository) error {
	// Isolate the sweeper, replay and policy reconciliation. A failed sweep
	// must not prevent a different user's charge or drain from making progress.
	sweepCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	sweepErr := s.RecoverExpired(sweepCtx)
	cancel()
	fxCtx, cancelFX := context.WithTimeout(ctx, 5*time.Second)
	fxErr := s.RecoverFX(fxCtx)
	cancelFX()
	replayCtx, cancelReplay := context.WithTimeout(ctx, 25*time.Second)
	replayErr := replayDaily(replayCtx, s, bills)
	cancelReplay()
	drainErr := s.ResumeDrains(ctx)
	return errors.Join(sweepErr, fxErr, replayErr, drainErr)
}
func replayDaily(ctx context.Context, s *aibudget.Store, bills UsageBillingRepository) error {
	// The claim is only a lease. A busy owner goes to the back of the queue,
	// without consuming a retry. The advisory probe ends with this statement.
	claim := uuid.NewString()
	rows, err := s.DB.QueryContext(ctx, `WITH due AS MATERIALIZED (
 SELECT id,command#>>'{Daily,UID}' owner_id FROM yms_budget_pending WHERE created_at<now()-interval '1 minute'
 AND failure IS DISTINCT FROM 'conflict' AND failure IS DISTINCT FROM 'invalid'
 AND (retry_after IS NULL OR retry_after<=now()) AND (claim_until IS NULL OR claim_until<=now())
 ORDER BY greatest(coalesce(retry_after,created_at),claim_until),id LIMIT 100 FOR UPDATE SKIP LOCKED)
 UPDATE yms_budget_pending p SET claim_id=$1,
 claim_until=CASE WHEN pg_try_advisory_xact_lock(hashtextextended('ym-budget:'||coalesce(due.owner_id,''),0))
 THEN now()+interval '90 seconds' ELSE now() END
 FROM due WHERE p.id=due.id RETURNING p.id,p.command,p.claim_until>now()`, claim)
	if err != nil {
		return err
	}
	defer func() {
		// Only unstarted/unfinished commands still have our claim. Do not touch
		// a later executor or charge backoff to work we never attempted.
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		if _, e := s.DB.ExecContext(cleanup, "UPDATE yms_budget_pending SET claim_id=NULL,claim_until=now() WHERE claim_id=$1", claim); e != nil {
			slog.Error("release budget replay claims", "error", e)
		}
	}()
	defer func() { _ = rows.Close() }()
	type item struct {
		id  string
		cmd UsageBillingCommand
	}
	groups := map[int64][]item{}
	for rows.Next() {
		var b item
		var raw []byte
		var ready bool
		if err = rows.Scan(&b.id, &raw, &ready); err != nil {
			return err
		}
		if !ready {
			continue
		}
		var uid int64
		if json.Unmarshal(raw, &b.cmd) == nil && b.cmd.Daily != nil {
			uid = b.cmd.Daily.UID
		} else {
			b.cmd.Daily = nil
		}
		groups[uid] = append(groups[uid], b)
	}
	if err = rows.Err(); err != nil {
		return err
	}
	if err = rows.Close(); err != nil {
		return err
	}
	var workers errgroup.Group
	workers.SetLimit(4)
	for _, items := range groups {
		workers.Go(func() error {
			for _, b := range items {
				if err := ctx.Err(); err != nil {
					return err
				}
				c := b.cmd
				failure := "invalid"
				if c.Daily != nil && c.Daily.ID == b.id && c.Daily.UID > 0 && c.RequestID != "" {
					// Limit one slow transaction even if the owner was unlocked when claimed.
					attempt, cancelAttempt := context.WithTimeout(ctx, 3*time.Second)
					var applyErr error
					if lanes, ok := bills.(*UsageBillingLaneCombiner); ok {
						started, e := lanes.tryReplay(attempt, &c)
						if !started {
							cancelAttempt()
							break
						}
						applyErr = e
					} else {
						_, applyErr = bills.Apply(attempt, &c)
					}
					cancelAttempt()
					if applyErr == nil {
						save, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
						_, saveErr := s.DB.ExecContext(save, "DELETE FROM yms_budget_pending WHERE id=$1 AND claim_id=$2", b.id, claim)
						cancel()
						if saveErr != nil {
							return saveErr
						}
						continue
					}
					failure = "retry"
					if errors.Is(applyErr, ErrUsageBillingRequestConflict) {
						failure = "conflict"
					}
				}
				slog.Error("daily replay failed", "ticket", b.id, "reason", failure)
				save, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
				_, saveErr := s.DB.ExecContext(save, `UPDATE yms_budget_pending SET failure=$2,claim_id=NULL,claim_until=NULL,
 attempts=attempts+1,retry_after=now()+make_interval(mins=>least(60,1<<least(attempts,6)))
 WHERE id=$1 AND claim_id=$3`, b.id, failure, claim)
				cancel()
				if saveErr != nil {
					return saveErr
				}
			}
			return nil
		})
	}
	if err = workers.Wait(); err != nil {
		return err
	}
	// Bounded cleanup only for confirmed, mirrored entries outside retention.
	// Permanent assistant receipts pin their ticket even after settlement.
	_, err = s.DB.ExecContext(ctx, `DELETE FROM yms_budget_entries WHERE id IN (
 SELECT e.id FROM yms_budget_entries e JOIN yms_budget_rollup r USING(uid,day,client,model)
 WHERE e.day<$1::date-89 AND e.state='settled' AND NOT r.dirty
 AND NOT EXISTS(SELECT 1 FROM yms_assistant_sends a WHERE a.ticket=e.id)
 AND NOT EXISTS(SELECT 1 FROM yms_budget_pending p WHERE p.id=e.id)
 AND NOT EXISTS(SELECT 1 FROM yms_budget_events v WHERE v.uid=e.uid AND v.day=e.day AND v.acked_at IS NULL)
 ORDER BY e.day,e.uid,e.id LIMIT 1000)`, aibudget.Today())
	return err
}
