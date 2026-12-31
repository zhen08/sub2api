// Package aibudget implements YunMoStar's CNY ledger, independent of wallet balances.
package aibudget

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"github.com/google/uuid"
	"github.com/shopspring/decimal"
	"log/slog"
	"sync/atomic"
	"time"
)

var Zone = time.FixedZone("Asia/Shanghai", 8*3600)
var ErrBusy = errors.New("ai_budget_inflight")
var ErrExceeded = errors.New("ai_budget_exceeded")
var ErrDisabled = errors.New("ai_budget_disabled")
var ErrReview = errors.New("ai_budget_review_required")
var ErrPrice = errors.New("ai_budget_price_unavailable")
var ErrConflict = errors.New("ai_budget_version_conflict")

type Store struct {
	DB     *sql.DB
	Priced func(string) bool
}
type Ticket struct {
	ID                     string
	UID, Key               int64
	Day, Client, Requested string
	At                     time.Time
	FX                     int64
	Held                   bool
	Dispatched             *atomic.Int32 `json:"-"`
}
type Charge struct {
	Unpriced     bool
	MissingUsage bool
	Ticket
	USD                        string
	Model, Upstream            string
	Input, Read, Write, Output int
}

// Cleanup errors must not replace the original admission or settlement error.
func rollbackTx(tx *sql.Tx) {
	if err := tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
		slog.Warn("daily budget transaction rollback failed", "error", err)
	}
}

func closeRows(rows *sql.Rows) {
	if err := rows.Close(); err != nil {
		slog.Warn("daily budget result cleanup failed", "error", err)
	}
}

func Today() string { return time.Now().In(Zone).Format(time.DateOnly) }
func ResetSeconds() int {
	t := time.Now().In(Zone)
	return 86400 - t.Hour()*3600 - t.Minute()*60 - t.Second()
}
func (s *Store) Policy(ctx context.Context, uid int64) (string, error) {
	return readPolicy(ctx, s.DB, uid)
}
func readPolicy(ctx context.Context, db interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, uid int64) (string, error) {
	var m string
	err := db.QueryRowContext(ctx, "SELECT CASE WHEN disabled THEN 'disabled' WHEN draining IS NOT NULL THEN 'draining' ELSE mode END FROM yms_budget_policy WHERE uid=$1", uid).Scan(&m)
	if errors.Is(err, sql.ErrNoRows) {
		return "unlimited", nil
	}
	return m, err
}
func fx(ctx context.Context, db interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}, day string) (int64, error) {
	var id int64
	err := db.QueryRowContext(ctx, "select version from yms_budget_day_fx where day=$1", day).Scan(&id)
	if !errors.Is(err, sql.ErrNoRows) {
		return id, err
	}
	_, err = db.ExecContext(ctx, `INSERT INTO yms_budget_day_fx SELECT $1::date,version FROM yms_budget_fx WHERE effective <= $1 ORDER BY effective DESC,version DESC LIMIT 1 ON CONFLICT DO NOTHING`, day)
	if err != nil {
		return 0, err
	}
	err = db.QueryRowContext(ctx, "select version from yms_budget_day_fx where day=$1", day).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return id, err
}
func lock(ctx context.Context, tx *sql.Tx, uid int64) error {
	_, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(hashtextextended('ym-budget:'||$1::text,0))", fmt.Sprint(uid))
	return err
}
func ensureDay(ctx context.Context, tx *sql.Tx, u int64, d string) error {
	_, err := tx.ExecContext(ctx, "INSERT INTO yms_budget_daily(uid,day) VALUES ($1,$2) ON CONFLICT DO NOTHING", u, d)
	return err
}
func (s *Store) Admit(ctx context.Context, uid, key int64, client, model string) (*Ticket, error) {
	return s.AdmitEstimated(ctx, uid, key, client, model, nil)
}
func (s *Store) AdmitEstimated(ctx context.Context, uid, key int64, client, model string, estimate func() (float64, bool)) (*Ticket, error) {
	now := time.Now().In(Zone)
	t := &Ticket{ID: uuid.NewString(), At: now, UID: uid, Key: key, Day: now.Format(time.DateOnly), Client: client, Requested: model}
	m, err := s.Policy(ctx, uid)
	if err != nil {
		return nil, err
	}
	if m == "draining" {
		return nil, ErrBusy
	}
	if m == "paused" || m == "disabled" {
		return nil, ErrDisabled
	}
	t.FX, err = fx(ctx, s.DB, t.Day)
	if err != nil {
		return nil, err
	}
	// Resolve prices outside the user lock. Validate the observed policy under
	// the same lock used by Update before returning any price/admission decision.
	for attempt := 0; attempt < 3; attempt++ {
		ticket, err := s.admitPolicy(ctx, t, m, estimate)
		if !errors.Is(err, errPolicyChanged) {
			return ticket, err
		}
		m, err = s.Policy(ctx, uid)
		if err != nil {
			return nil, err
		}
	}
	return nil, ErrBusy
}

var errPolicyChanged = errors.New("budget policy changed")

func (s *Store) admitPolicy(ctx context.Context, t *Ticket, m string, estimate func() (float64, bool)) (*Ticket, error) {
	uid, key, client, model := t.UID, t.Key, t.Client, t.Requested
	var estimateUSD decimal.Decimal
	priced := m == "limited" && t.FX != 0 && s.Priced != nil && s.Priced(model)
	if priced && estimate != nil {
		if v, ok := estimate(); ok && v > 0 {
			estimateUSD = decimal.NewFromFloat(v)
		}
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer rollbackTx(tx)
	if m == "unlimited" {
		_, err = tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock_shared(hashtextextended('ym-budget:'||$1::text,0))", fmt.Sprint(uid))
	} else {
		err = lock(ctx, tx, uid)
	}
	if err != nil {
		return nil, err
	}
	current, err := readPolicy(ctx, tx, uid)
	if err != nil {
		return nil, err
	}
	switch current {
	case "disabled", "paused":
		return nil, ErrDisabled
	case "draining":
		return nil, ErrBusy
	case "unlimited":
		// Assistant sends need a durable ticket before dispatch even when there
		// is no cap. A zero reservation distinguishes this from a limited hold.
		if client == "project_assistant" {
			if t.FX == 0 {
				return nil, ErrPrice
			}
			if err = ensureDay(ctx, tx, uid, t.Day); err != nil {
				return nil, err
			}
			_, err = tx.ExecContext(ctx, `INSERT INTO yms_budget_entries(id,uid,day,admitted,key_id,client,requested,model,state,reserved,lease,fx_version)
 VALUES($1,$2,$3,$4,$5,$6,$7,$7,'held',0,now()+interval '3 minutes',$8)`, t.ID, uid, t.Day, t.At, key, client, model, t.FX)
			if err != nil {
				return nil, err
			}
			t.Held = true
			return t, tx.Commit()
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO yms_budget_inflight(id,uid,lease,day,admitted,key_id,client,requested,fx_version)
 VALUES($1,$2,now()+interval '3 minutes',$3,$4,$5,$6,$7,nullif($8::bigint,0))`, t.ID, uid, t.Day, t.At, key, client, model, t.FX)
		if err != nil {
			return nil, err
		}
		return t, tx.Commit()
	}
	if current != m {
		return nil, errPolicyChanged
	}
	if !priced {
		return nil, ErrPrice
	}
	if err = ensureDay(ctx, tx, uid, t.Day); err != nil {
		return nil, err
	}
	var cap, spent, held decimal.Decimal
	var active int
	err = tx.QueryRowContext(ctx, `SELECT p.cap,d.spent,coalesce(sum(e.reserved),0),count(e.id)
 FROM yms_budget_policy p JOIN yms_budget_daily d USING(uid)
 LEFT JOIN yms_budget_entries e ON e.uid=p.uid AND e.day=d.day AND e.state='held' AND e.lease>now()
 WHERE p.uid=$1 AND d.day=$2 AND p.mode='limited' AND NOT p.disabled AND p.draining IS NULL GROUP BY p.cap,d.spent`, uid, t.Day).Scan(&cap, &spent, &held, &active)
	if err != nil {
		return nil, err
	}
	if !spent.LessThan(cap) {
		return nil, ErrExceeded
	}
	var unposted bool
	if err = tx.QueryRowContext(ctx, "SELECT yms_budget_unposted($1,$2)", uid, t.Day).Scan(&unposted); err != nil {
		return nil, err
	}
	if unposted {
		return nil, ErrBusy
	}
	var unresolved bool
	if err = tx.QueryRowContext(ctx, `SELECT yms_budget_review_required($1,$2)`, uid, t.Day).Scan(&unresolved); err != nil {
		return nil, err
	}
	if unresolved {
		return nil, ErrReview
	}
	available := cap.Sub(spent).Sub(held)
	if !available.IsPositive() || active >= 3 || active > 0 && !spent.LessThan(cap.Mul(decimal.New(8, -1))) {
		return nil, ErrBusy
	}
	// Bound history per model and client. With no samples use the pilot ceiling.
	var estimateCNY decimal.Decimal
	ceiling := cap.Mul(decimal.New(2, -1))
	err = tx.QueryRowContext(ctx, `SELECT greatest($1::numeric*f.rate,coalesce((SELECT percentile_disc(0.90) WITHIN GROUP (ORDER BY amount) FROM
 (SELECT cny amount FROM yms_budget_entries WHERE uid=$2 AND requested=$3 AND client=$4 AND state='settled' ORDER BY admitted DESC LIMIT 100) h),$5::numeric))
 FROM yms_budget_fx f WHERE f.version=$6`, estimateUSD, uid, model, client, ceiling, t.FX).Scan(&estimateCNY)
	if err != nil {
		return nil, err
	}
	hold := decimal.Min(available, ceiling, decimal.Max(decimal.New(1, -2), estimateCNY))
	_, err = tx.ExecContext(ctx, `INSERT INTO yms_budget_entries(id,uid,day,admitted,key_id,client,requested,model,state,reserved,lease,fx_version)
 VALUES($1,$2,$3,$4,$5,$6,$7,$7,'held',$8,now()+interval '3 minutes',$9)`, t.ID, uid, t.Day, t.At, key, client, model, hold, t.FX)
	if err != nil {
		return nil, err
	}
	t.Held = true
	return t, tx.Commit()
}
func (s *Store) Renew(t *Ticket) func() {
	renew := "UPDATE yms_budget_entries SET lease=now()+interval '3 minutes' WHERE id=$1 AND state='held' AND lease>now()"
	if !t.Held {
		renew = "UPDATE yms_budget_inflight SET lease=now()+interval '3 minutes' WHERE id=$1 AND lease>now()"
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		tick := time.NewTicker(30 * time.Second)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				res, err := s.DB.ExecContext(ctx, renew, t.ID)
				if err == nil {
					if n, _ := res.RowsAffected(); n == 0 {
						return
					}
				}
			}
		}
	}()
	return cancel
}

// Prepare takes locks in a stable order before any batch charge is posted.
func Prepare(ctx context.Context, tx *sql.Tx, c *Charge) error {
	if err := lock(ctx, tx, c.UID); err != nil {
		return err
	}
	return ensureDay(ctx, tx, c.UID, c.Day)
}
func Settle(ctx context.Context, tx *sql.Tx, c *Charge) error {
	if !c.Held {
		if _, err := tx.ExecContext(ctx, "DELETE FROM yms_budget_inflight WHERE id=$1", c.ID); err != nil {
			return err
		}
	}
	version := c.FX
	// An unlimited call admitted before today's initial FX publication may
	// settle after it. Never substitute today's rate for another billing day.
	if version == 0 && c.Day == Today() {
		var err error
		version, err = fx(ctx, tx, c.Day)
		if err != nil {
			return err
		}
	}
	var amount decimal.NullDecimal
	err := tx.QueryRowContext(ctx, `INSERT INTO yms_budget_entries AS e(id,uid,day,admitted,key_id,client,requested,model,upstream,state,fx_version,usd,cny,uncached,cached,written,output,revision,needs_review,meter_missing)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,CASE WHEN $17 THEN 'unknown' WHEN $10::bigint=0 OR $16 THEN 'unpriced' ELSE 'settled' END,nullif($10,0),CASE WHEN NOT ($16 OR $17) THEN $11::numeric(20,10) END,CASE WHEN NOT ($16 OR $17) THEN $11::numeric(20,10) END*(SELECT rate FROM yms_budget_fx WHERE version=$10),$12,$13,$14,$15,1,$17,$17)
 ON CONFLICT(id) DO UPDATE SET model=excluded.model,upstream=excluded.upstream,state=excluded.state,lease_expired=false,needs_review=excluded.needs_review,meter_missing=excluded.meter_missing,fx_version=excluded.fx_version,usd=excluded.usd,cny=excluded.cny,uncached=excluded.uncached,cached=excluded.cached,written=excluded.written,output=excluded.output,reserved=0,lease=NULL,revision=e.revision+1,changed_at=now()
 WHERE e.uid=excluded.uid AND e.state IN ('held','unknown') RETURNING cny`, c.ID, c.UID, c.Day, c.At, c.Key, c.Client, c.Requested, c.Model, c.Upstream, version, c.USD, c.Input, c.Read, c.Write, c.Output, c.Unpriced, c.MissingUsage).Scan(&amount)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil || !amount.Valid {
		return err
	}
	_, err = tx.ExecContext(ctx, "UPDATE yms_budget_daily SET spent=spent+$3 WHERE uid=$1 AND day=$2", c.UID, c.Day, amount.Decimal)
	if err != nil {
		return err
	}
	return Notify(ctx, tx, c.UID, c.Day)
}
func Notify(ctx context.Context, tx *sql.Tx, uid int64, day string) error {
	_, err := tx.ExecContext(ctx, `SELECT yms_budget_notify($1,$2)`, uid, day)
	return err
}

// Release is only for a proven unused ticket. Never erase a settled charge or
// a durable command awaiting replay, including when cleanup runs twice.
func (s *Store) Release(ctx context.Context, t *Ticket) error {
	if t.Dispatched != nil && t.Dispatched.Load() != 0 {
		return nil
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer rollbackTx(tx)
	if err = lock(ctx, tx, t.UID); err != nil {
		return err
	}
	// A delayed, definitive rejection may arrive after the sweeper. Keep the
	// original snapshot, but never clear a partial meter or a queued charge.
	_, err = tx.ExecContext(ctx, `WITH flight AS (
 DELETE FROM yms_budget_inflight WHERE id=$1 AND uid=$2
 AND NOT EXISTS(SELECT 1 FROM yms_budget_pending WHERE id=$1)
 ), cleared AS (
 DELETE FROM yms_budget_entries e WHERE e.id=$1 AND e.uid=$2 AND
 (state='held' OR (state='unknown' AND lease_expired AND NOT meter_missing
 AND usd IS NULL AND cny IS NULL AND uncached=0 AND cached=0 AND written=0 AND output=0))
 AND NOT EXISTS(SELECT 1 FROM yms_budget_pending WHERE id=$1) RETURNING e.*
 )
 INSERT INTO yms_budget_auto_releases(id,snapshot)
 SELECT id,to_jsonb(c) FROM cleared c WHERE lease_expired`, t.ID, t.UID)
	if err != nil {
		return err
	}
	return tx.Commit()
}
func DiscardDuplicate(ctx context.Context, tx *sql.Tx, c *Charge) error {
	if !c.Held {
		if _, err := tx.ExecContext(ctx, "DELETE FROM yms_budget_inflight WHERE id=$1 AND uid=$2", c.ID, c.UID); err != nil {
			return err
		}
	}
	// Replaying a committed command after a crash before clearDaily must
	// preserve its missing-meter liability. Only discard unused reservations.
	_, err := tx.ExecContext(ctx, "DELETE FROM yms_budget_entries WHERE id=$1 AND uid=$2 AND state IN ('held','unknown') AND NOT meter_missing", c.ID, c.UID)
	return err
}
