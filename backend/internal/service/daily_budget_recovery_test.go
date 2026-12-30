package service

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/aibudget"
	"github.com/google/uuid"
	_ "github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

type recoveryLedger struct {
	UsageBillingRepository
	db *sql.DB
}

func (l recoveryLedger) Apply(ctx context.Context, c *UsageBillingCommand) (*UsageBillingApplyResult, error) {
	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	if err = aibudget.Prepare(ctx, tx, c.Daily); err != nil {
		return nil, err
	}
	if err = aibudget.Settle(ctx, tx, c.Daily); err != nil {
		return nil, err
	}
	return &UsageBillingApplyResult{Applied: true}, tx.Commit()
}

// Run the writer in a real child process. Exit without executing deferred cleanup
// once PostgreSQL has committed the metering command, before the billing call.
func TestDailyBudgetProcessRecovery(t *testing.T) {
	dsn := os.Getenv("YMS_TEST_PG")
	if dsn == "" {
		t.Skip("isolated PostgreSQL required")
	}
	ctx := context.Background()
	if schema := os.Getenv("YMS_TEST_CRASH_CHILD"); strings.HasPrefix(schema, "ym_crash_") {
		db, err := sql.Open("postgres", dsn+"&search_path="+schema)
		require.NoError(t, err)
		store := &aibudget.Store{DB: db, Priced: func(string) bool { return true }}
		key := &APIKey{ID: 42, User: &User{Source: YunMoStarSource, SourceID: "15"}, Budget: store, Source: YunMoStarSource, SourceID: "relay-42", Tags: []string{"client:gemini"}}
		_, err = key.ReserveDaily(ctx, "model", nil)
		require.NoError(t, err)
		require.Equal(t, "codex", key.Ticket.Client)
		cmd := &UsageBillingCommand{APIKeyID: key.ID, RequestID: "crash", Daily: makeCharge(key, &UsageLog{Model: "model", ActualCost: 3.9, InputTokens: 50})}
		require.NoError(t, persistDaily(ctx, store, cmd))
		os.Exit(34)
	}
	s, schema := newRecoveryStore(t, ctx, dsn)
	db := s.DB
	var err error
	key := &APIKey{ID: 1, Budget: s, User: &User{SourceID: "15", Source: YunMoStarSource}}
	for _, uid := range []string{"15", "16"} {
		key.User.SourceID = uid
		for _, status := range []int{-2, -1, 400, 429, 503} {
			parent, cancel := context.WithCancel(WithDailyBudget(ctx))
			done, e := key.ReserveDaily(parent, "demo", nil)
			require.NoError(t, e)
			if status == -2 {
				markDailyWS(parent)
				rejectDailyWS(parent)
			}
			if status > 0 {
				_, finish := TraceDailyAttempt(parent)
				finish(status)
			}
			cancel()
			done()
			done()
		}
	}
	var count int
	require.NoError(t, db.QueryRow("SELECT (SELECT count(*) FROM yms_budget_entries)+(SELECT count(*) FROM yms_budget_inflight)").Scan(&count))
	require.Zero(t, count)
	key.User.SourceID = "15"
	var tickets []string
	for i := 0; i < 3; i++ {
		parent := WithDailyBudget(ctx)
		done, e := key.ReserveDaily(parent, "demo", nil)
		require.NoError(t, e)
		tickets = append(tickets, key.Ticket.ID)
		_, finish := TraceDailyAttempt(parent)
		finish(200)
		_, failover := TraceDailyAttempt(parent)
		failover(429)
		done()
	}
	_, err = db.Exec("UPDATE yms_budget_entries SET lease=now()-interval '1 second'")
	require.NoError(t, err)
	require.NoError(t, recoverDaily(ctx, s, nil))
	_, err = key.ReserveDaily(ctx, "demo", nil)
	require.ErrorIs(t, err, aibudget.ErrReview)
	for _, id := range tickets {
		for _, want := range []bool{true, false} {
			var ok bool
			require.NoError(t, db.QueryRow("SELECT yms_budget_resolve_unknown($1,7,'upstream confirms no usage')", id).Scan(&ok))
			require.Equal(t, want, ok)
		}
	}
	require.NoError(t, db.QueryRow("SELECT calls+unresolved FROM yms_budget_rollup WHERE model='demo'").Scan(&count))
	require.Zero(t, count)
	require.NoError(t, db.QueryRow("SELECT count(*) FROM yms_budget_reviews").Scan(&count))
	require.Equal(t, 3, count)
	executable, err := os.Executable()
	require.NoError(t, err)
	cmd := exec.CommandContext(ctx, executable, "-test.run=^TestDailyBudgetProcessRecovery$")
	cmd.Env = append(os.Environ(), "YMS_TEST_CRASH_CHILD="+schema)
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 34 {
		t.Fatalf("unexpected writer exit %v %s", err, out)
	}
	// Accelerate the lease timeout only. No result is synthesized in the reader.
	_, err = db.Exec("UPDATE yms_budget_entries SET lease=now()-interval '1 minute';UPDATE yms_budget_pending SET created_at=now()-interval '2 minutes'")
	require.NoError(t, err)
	db.SetMaxOpenConns(1)
	require.NoError(t, recoverDaily(ctx, s, recoveryLedger{db: db}))
	require.NoError(t, recoverDaily(ctx, s, recoveryLedger{db: db}))
	var ok bool
	require.NoError(t, db.QueryRow(`SELECT spent=27.3 AND alerts=3 AND
 (SELECT count(*)=1 FROM yms_budget_rollup WHERE calls=1 AND cost=27.3 AND unresolved=0 AND uncached=50) AND
 (SELECT count(*)=1 FROM yms_budget_events WHERE levels=3) AND NOT EXISTS(SELECT 1 FROM yms_budget_pending)
 FROM yms_budget_daily WHERE uid=15`).Scan(&ok))
	require.True(t, ok)
}

func newRecoveryStore(t *testing.T, ctx context.Context, dsn string) (*aibudget.Store, string) {
	t.Helper()
	if dsn == "" {
		t.Skip("isolated PostgreSQL required")
	}
	root, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, root.Close()) })
	schema := "ym_crash_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	_, err = root.Exec("CREATE SCHEMA " + schema)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := root.Exec("DROP SCHEMA " + schema + " CASCADE")
		require.NoError(t, err)
	})
	db, err := sql.Open("postgres", dsn+"&search_path="+schema)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	mig, err := os.ReadFile("../../migrations/253_yunmostar_budget.sql")
	require.NoError(t, err)
	sends, err := os.ReadFile("../../migrations/254_yunmostar_assistant_sends.sql")
	require.NoError(t, err)
	_, err = db.Exec(string(mig) + string(sends) + `INSERT INTO yms_budget_clients VALUES('relay-42',15,'codex');`)
	require.NoError(t, err)
	s := &aibudget.Store{DB: db}
	_, err = s.Update(ctx, aibudget.Change{Actor: 1, Operation: "fx", Reason: "test", Rate: "7", From: aibudget.Today()})
	require.NoError(t, err)
	_, err = s.Update(ctx, aibudget.Change{Actor: 1, Operation: "cap", Reason: "test", UID: 15, Mode: "limited", Cap: "30"})
	require.NoError(t, err)
	s.Priced = func(string) bool { return true }
	return s, schema
}

func TestDailyBudgetCleanupPreservesAssistantReceipt(t *testing.T) {
	ctx := context.Background()
	s, _ := newRecoveryStore(t, ctx, os.Getenv("YMS_TEST_PG"))
	assistant, ordinary := uuid.NewString(), uuid.NewString()
	_, err := s.DB.ExecContext(ctx, `INSERT INTO yms_budget_entries
 (id,uid,day,admitted,key_id,client,requested,model,state,usd,cny,uncached,output)
 SELECT id,15,$1::date-90,now()-interval '90 days',42,'codex','model','model','settled',1,7,11,7
 FROM (VALUES ($2::uuid),($3::uuid)) AS tickets(id)`, aibudget.Today(), assistant, ordinary)
	require.NoError(t, err)
	_, err = s.DB.ExecContext(ctx, `INSERT INTO yms_assistant_sends
 (send_id,gateway_id,uid,key_id,account_id,model,epoch,request_digest,phase,reason,attempt_id,ticket,status,prompt_tokens,completion_tokens)
 VALUES ($1,$2,15,42,1,'model','epoch',repeat('a',64),'settled','settled',$3,$4,200,11,7)`,
		uuid.NewString(), uuid.NewString(), uuid.NewString(), assistant)
	require.NoError(t, err)
	_, err = s.DB.ExecContext(ctx, "UPDATE yms_budget_rollup SET dirty=false")
	require.NoError(t, err)

	require.NoError(t, replayDaily(ctx, s, nil))
	var ok bool
	require.NoError(t, s.DB.QueryRowContext(ctx, `SELECT
 EXISTS(SELECT 1 FROM yms_assistant_sends a JOIN yms_budget_entries e ON a.ticket=e.id WHERE e.id=$1)
 AND NOT EXISTS(SELECT 1 FROM yms_budget_entries WHERE id=$2)
 AND EXISTS(SELECT 1 FROM yms_budget_rollup WHERE calls=2 AND cost=14 AND NOT dirty)`, assistant, ordinary).Scan(&ok))
	require.True(t, ok)
}

type failingBudgetLedger struct {
	UsageBillingRepository
	failures int
}

func (l *failingBudgetLedger) Apply(ctx context.Context, c *UsageBillingCommand) (*UsageBillingApplyResult, error) {
	if c.RequestID == "conflict" {
		l.failures++
		return nil, ErrUsageBillingRequestConflict
	}
	if c.RequestID == "debt" {
		return nil, errors.New("injected billing outage")
	}
	return l.UsageBillingRepository.Apply(ctx, c)
}

func TestDailyBudgetDrainDebt(t *testing.T) {
	ctx := context.Background()
	s, _ := newRecoveryStore(t, ctx, os.Getenv("YMS_TEST_PG"))
	db := s.DB
	for _, uid := range []int64{16, 17, 15} {
		ticket, err := s.Admit(ctx, uid, 42, "codex", "model")
		require.NoError(t, err)
		c := &UsageBillingCommand{APIKeyID: 42, RequestID: "debt", Daily: &aibudget.Charge{Ticket: *ticket, USD: "8", Model: "model", Input: 10000}}
		require.NoError(t, persistDaily(ctx, s, c))
		intent := aibudget.Change{Actor: 1, Operation: uuid.NewString(), Reason: "cap", UID: uid, Mode: "limited", Cap: "30"}
		if uid != 15 {
			_, err = s.Update(ctx, intent)
			require.ErrorIs(t, err, aibudget.ErrBusy)
		}
		_, err = db.Exec(`UPDATE yms_budget_inflight SET lease=now()-interval '1 minute'; UPDATE yms_budget_pending SET created_at=now()-interval '4 minutes'`)
		require.NoError(t, err)
		require.NoError(t, recoverDaily(ctx, s, &failingBudgetLedger{}))
		if uid != 15 {
			_, err = s.Update(ctx, intent)
			require.ErrorIs(t, err, aibudget.ErrBusy)
			mode, e := s.Policy(ctx, uid)
			require.NoError(t, e)
			require.Equal(t, "draining", mode)
		}
		_, err = s.Admit(ctx, uid, 42, "codex", "model")
		require.ErrorIs(t, err, aibudget.ErrBusy)
		if uid == 17 {
			_, err = db.Exec("UPDATE yms_budget_policy SET drain_until=now()-interval '1 second' WHERE uid=17")
			require.NoError(t, err)
			require.NoError(t, s.ResumeDrains(ctx))
		}
		_, err = db.Exec("UPDATE yms_budget_pending SET retry_after=now()")
		require.NoError(t, err)
		for range 2 {
			require.NoError(t, recoverDaily(ctx, s, recoveryLedger{db: db}))
		}
		var ok bool
		require.NoError(t, db.QueryRow("SELECT spent=56 FROM yms_budget_daily WHERE uid=$1", uid).Scan(&ok))
		require.True(t, ok)
		_, err = s.Admit(ctx, uid, 42, "codex", "model")
		if uid == 17 {
			require.ErrorIs(t, err, aibudget.ErrDisabled)
		} else {
			require.ErrorIs(t, err, aibudget.ErrExceeded)
		}
	}
}

func TestDailyBudgetReplayIsolation(t *testing.T) {
	ctx := context.Background()
	s, _ := newRecoveryStore(t, ctx, os.Getenv("YMS_TEST_PG"))
	db := s.DB
	_, err := db.Exec(`INSERT INTO yms_budget_pending(id,command,created_at)
 SELECT id,jsonb_build_object('Daily',jsonb_build_object('ID',id,'UID',16,'Day', $1::text),'RequestID','conflict'),now()-interval '5 minutes'
 FROM (SELECT gen_random_uuid() id FROM generate_series(1,100)) q`, aibudget.Today())
	require.NoError(t, err)
	ticket, err := s.Admit(ctx, 15, 42, "codex", "model")
	require.NoError(t, err)
	c := &UsageBillingCommand{RequestID: "valid", Daily: &aibudget.Charge{Ticket: *ticket, USD: "2", Model: "model"}}
	require.NoError(t, persistDaily(ctx, s, c))
	_, err = db.Exec("UPDATE yms_budget_pending SET created_at=now()-interval '2 minutes' WHERE id=$1", ticket.ID)
	require.NoError(t, err)
	bills := &failingBudgetLedger{UsageBillingRepository: recoveryLedger{db: db}}
	for range 3 {
		require.NoError(t, recoverDaily(ctx, s, bills))
	}
	require.Equal(t, 100, bills.failures)
	var ok bool
	require.NoError(t, db.QueryRow("SELECT spent=14 AND (SELECT count(*)=100 AND bool_and(failure='conflict') FROM yms_budget_pending) FROM yms_budget_daily WHERE uid=15").Scan(&ok))
	require.True(t, ok)
	for _, action := range []string{"duplicate", "replay"} {
		var id string
		require.NoError(t, db.QueryRow("SELECT id FROM yms_budget_pending WHERE failure='conflict' LIMIT 1").Scan(&id))
		for _, want := range []bool{true, false} {
			require.NoError(t, db.QueryRow("SELECT yms_budget_review_conflict($1,7,'verified evidence',$2)", id, action).Scan(&ok))
			require.Equal(t, want, ok)
		}
	}
	require.NoError(t, db.QueryRow(`SELECT count(*)=99 AND count(*) filter(where failure IS NULL AND command->>'RequestID'='ym-reviewed:'||id::text)=1 AND (SELECT count(*)=2 FROM yms_budget_corrections) FROM yms_budget_pending`).Scan(&ok))
	require.True(t, ok)
}

func TestDailyBudgetLostUnlimited(t *testing.T) {
	ctx := WithDailyBudget(context.Background())
	s, _ := newRecoveryStore(t, ctx, os.Getenv("YMS_TEST_PG"))
	k := &APIKey{ID: 42, Budget: s, User: &User{SourceID: "16", Source: YunMoStarSource}}
	done, e := k.ReserveDaily(ctx, "demo", nil)
	require.NoError(t, e)
	_, finish := TraceDailyAttempt(ctx)
	finish(200)
	done()
	_, e = s.Update(ctx, aibudget.Change{Actor: 1, Operation: "switch", Reason: "limit", UID: 16, Mode: "limited", Cap: "30"})
	require.ErrorIs(t, e, aibudget.ErrBusy)
	_, e = s.DB.Exec("UPDATE yms_budget_inflight SET lease=now()-interval '1 second'")
	require.NoError(t, e)
	require.NoError(t, recoverDaily(ctx, s, nil))
	require.NoError(t, s.Release(ctx, k.Ticket))
	var ok bool
	require.NoError(t, s.DB.QueryRow("SELECT state='unknown' AND key_id=42 AND day=$2 AND requested='demo' AND fx_version IS NOT NULL FROM yms_budget_entries WHERE id=$1", k.Ticket.ID, k.Ticket.Day).Scan(&ok))
	require.True(t, ok)
	mode, e := s.Policy(ctx, 16)
	require.NoError(t, e)
	require.Equal(t, "draining", mode)
	_, e = s.Admit(ctx, 16, 42, "codex", "demo")
	require.ErrorIs(t, e, aibudget.ErrBusy)
	charge := &UsageBillingCommand{Daily: &aibudget.Charge{Ticket: *k.Ticket, Model: "demo", USD: "5", Input: 100}}
	for range 2 {
		_, e = (recoveryLedger{db: s.DB}).Apply(ctx, charge)
		require.NoError(t, e)
	}
	require.NoError(t, s.ResumeDrains(ctx))
	_, e = s.Admit(ctx, 16, 42, "codex", "demo")
	require.ErrorIs(t, e, aibudget.ErrExceeded)
	require.NoError(t, s.DB.QueryRow("select spent=35 and (select calls=1 and unresolved=0 from yms_budget_rollup where uid=16) from yms_budget_daily where uid=16").Scan(&ok))
	require.True(t, ok)
}
func TestDailyBudgetRecoveryLocks(t *testing.T) {
	ctx := context.Background()
	s, _ := newRecoveryStore(t, ctx, os.Getenv("YMS_TEST_PG"))
	a, e := s.Admit(ctx, 15, 1, "codex", "gpt-5.1")
	require.NoError(t, e)
	b, e := s.Admit(ctx, 15, 2, "codex", "gpt-5.1")
	require.NoError(t, e)
	_, e = s.DB.Exec("UPDATE yms_budget_entries SET lease=now()-interval '1 minute'")
	require.NoError(t, e)
	var first string
	require.NoError(t, s.DB.QueryRow("select id from yms_budget_entries where state='held' and lease<=now() limit 1").Scan(&first))
	if first == b.ID {
		a, b = b, a
	}
	tx, e := s.DB.BeginTx(ctx, nil)
	require.NoError(t, e)
	defer func() { _ = tx.Rollback() }()
	charge := func(x *aibudget.Ticket) *aibudget.Charge {
		return &aibudget.Charge{Ticket: *x, Model: "gpt-5.1", USD: "1", Input: 100}
	}
	require.NoError(t, aibudget.Prepare(ctx, tx, charge(b)))
	require.NoError(t, aibudget.Settle(ctx, tx, charge(b)))
	// The batch owns B and the user lock. Recovery must skip the entire
	// busy user, leaving A available to the same settlement transaction.
	sweep, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	require.NoError(t, recoverDaily(sweep, s, nil))
	require.NoError(t, aibudget.Settle(ctx, tx, charge(a)))
	require.NoError(t, tx.Commit())
	require.NoError(t, recoverDaily(ctx, s, nil))
	var ok bool
	require.NoError(t, s.DB.QueryRow("select spent=14 and (select count(*)=2 from yms_budget_entries where state='settled') from yms_budget_daily where uid=15").Scan(&ok))
	require.True(t, ok)
}

func TestDailyBudgetEventPageRecovery(t *testing.T) {
	ctx := context.Background()
	s, _ := newRecoveryStore(t, ctx, os.Getenv("YMS_TEST_PG"))
	_, e := s.DB.Exec("insert into yms_budget_events(uid,day,levels,spent,cap,reserved) select i,current_date,1,16,30,0 from generate_series(1,101) i")
	require.NoError(t, e)
	type event struct {
		ID       int64
		Attempts int
	}
	claim := func() []event {
		raw, e := s.ClaimEvents(ctx)
		require.NoError(t, e)
		var items []event
		require.NoError(t, json.Unmarshal(raw, &items))
		return items
	}
	first := claim()
	require.Len(t, first, 100)
	require.Equal(t, event{1, 1}, first[0])
	require.Equal(t, []event{{101, 1}}, claim())
	require.Empty(t, claim())
	_, e = s.DB.Exec("update yms_budget_events set acked_at=now() where id=101;update yms_budget_events set retry_after=now()")
	require.NoError(t, e)
	retry := claim()
	require.Len(t, retry, 100)
	require.Equal(t, event{1, 2}, retry[0])
}

func TestDailyBudgetLateReject(t *testing.T) {
	ctx := context.Background()
	s, _ := newRecoveryStore(t, ctx, os.Getenv("YMS_TEST_PG"))
	for _, uid := range []int64{15, 16} {
		parent := WithDailyBudget(ctx)
		k := &APIKey{ID: 42, Budget: s, User: &User{SourceID: fmt.Sprint(uid), Source: YunMoStarSource}}
		done, e := k.ReserveDaily(parent, "demo", nil)
		require.NoError(t, e)
		_, finish := TraceDailyAttempt(parent)
		_, e = s.DB.Exec("update yms_budget_entries set lease=now()-interval '1 second' where state='held';update yms_budget_inflight set lease=now()-interval '1 second'")
		require.NoError(t, e)
		require.NoError(t, recoverDaily(ctx, s, nil))
		finish(400)
		done()
		var left string
		require.NoError(t, s.DB.QueryRow("select coalesce(string_agg(state||':'||needs_review::text,','),'empty') from yms_budget_entries where uid=$1", uid).Scan(&left))
		require.Equal(t, "empty", left)
		done()
	}
	var audited int
	require.NoError(t, s.DB.QueryRow("select count(*) from yms_budget_auto_releases").Scan(&audited))
	require.Equal(t, 2, audited)
	_, e := s.Update(ctx, aibudget.Change{Actor: 1, Operation: "switch", Reason: "trial", UID: 16, Mode: "limited", Cap: "30"})
	require.NoError(t, e)
	_, e = s.DB.Exec("update yms_budget_policy set drain_until=now()-interval '1 sec' where uid=16")
	require.NoError(t, e)
	require.NoError(t, s.ResumeDrains(ctx))
	m, e := s.Policy(ctx, 16)
	require.NoError(t, e)
	require.Equal(t, "limited", m)
}
func TestDailyBudgetFX(t *testing.T) {
	ctx := context.Background()
	s, _ := newRecoveryStore(t, ctx, os.Getenv("YMS_TEST_PG"))
	_, e := s.DB.Exec("delete from yms_budget_day_fx;delete from yms_budget_fx")
	require.NoError(t, e)
	for i := 0; i < 2; i++ {
		tk, e := s.Admit(ctx, 16, 42, "codex", "demo")
		require.NoError(t, e)
		c := &UsageBillingCommand{RequestID: fmt.Sprintf("cmd-%d", i), Daily: &aibudget.Charge{Ticket: *tk, Model: "demo", USD: "4", Input: 200}}
		_, e = (recoveryLedger{db: s.DB}).Apply(ctx, c)
		require.NoError(t, e)
		if i == 0 {
			_, e = s.Update(ctx, aibudget.Change{From: aibudget.Today(), Rate: "7", Actor: 1, Operation: "fxinit", Reason: "test"})
			require.NoError(t, e)
		}
	}
	require.NoError(t, recoverDaily(ctx, s, nil))
	var info string
	require.NoError(t, s.DB.QueryRow("select sum(usd)||'USD -> '||sum(cny)||' CNY, unresolved '||count(*)filter(where cny is null) from yms_budget_entries").Scan(&info))
	p, e := s.Read(ctx, "daily-budget", 16, "", "", "", 0)
	require.NoError(t, e)
	require.Contains(t, info, "56.0000000000000000 CNY, unresolved 0")
	require.Contains(t, string(p), "56.0000000000000000")
	require.NoError(t, recoverDaily(ctx, s, nil))
	var correct bool
	require.NoError(t, s.DB.QueryRow("select spent=56 from yms_budget_daily where uid=16").Scan(&correct))
	require.True(t, correct)
}

// Test-only bridge for exercising the actual repository and billing lanes.
func DailyBudgetRecoveryForTest(ctx context.Context, s *aibudget.Store, b UsageBillingRepository) error {
	return recoverDaily(ctx, s, b)
}
func DailyBudgetStoreForTest(t *testing.T, ctx context.Context) *aibudget.Store {
	s, _ := newRecoveryStore(t, ctx, os.Getenv("YMS_TEST_PG"))
	return s
}
func DailyBudgetPersistForTest(ctx context.Context, s *aibudget.Store, c *UsageBillingCommand) error {
	return persistDaily(ctx, s, c)
}

func TestDailyBudgetBusyReplayBackoff(t *testing.T) {
	ctx := context.Background()
	s, _ := newRecoveryStore(t, ctx, os.Getenv("YMS_TEST_PG"))
	for _, u := range []int64{16, 15} {
		tk, e := s.Admit(ctx, u, 42, "codex", "demo")
		require.NoError(t, e)
		c := &UsageBillingCommand{RequestID: fmt.Sprintf("cmd-%d", u), Daily: &aibudget.Charge{Ticket: *tk, Model: "demo", USD: "1", Input: 200}}
		require.NoError(t, persistDaily(ctx, s, c))
		_, e = s.DB.Exec("UPDATE yms_budget_pending SET created_at=now()-interval '1 minute' * $2 where id=$1", tk.ID, u)
		require.NoError(t, e)
	}
	// A different schema in the same database still shares advisory locks.
	other, _ := newRecoveryStore(t, ctx, os.Getenv("YMS_TEST_PG"))
	tx, e := other.DB.Begin()
	require.NoError(t, e)
	defer func() { _ = tx.Rollback() }()
	_, e = tx.Exec("select pg_advisory_xact_lock(hashtextextended('ym-budget:16',0))")
	require.NoError(t, e)
	for i := 0; i < 7; i++ {
		// advance the queue clock only
		_, e = s.DB.Exec("update yms_budget_pending set retry_after=retry_after-interval '62 minutes'")
		require.NoError(t, e)
		slow, cancel := context.WithTimeout(ctx, 2*time.Second)
		e = replayDaily(slow, s, recoveryLedger{db: s.DB})
		cancel()
		require.NoError(t, e)
		var ok bool
		require.NoError(t, s.DB.QueryRow("SELECT count(*)=1 AND bool_and(attempts=0 AND retry_after IS NULL AND claim_id IS NULL AND command->>'RequestID'='cmd-16') FROM yms_budget_pending").Scan(&ok))
		require.True(t, ok)
	}
	require.NoError(t, tx.Rollback())
	require.NoError(t, replayDaily(ctx, s, recoveryLedger{db: s.DB}))
	var left int
	require.NoError(t, s.DB.QueryRow("SELECT count(*) FROM yms_budget_pending").Scan(&left))
	require.Zero(t, left)
	_, e = s.Admit(ctx, 15, 42, "codex", "demo")
	require.NoError(t, e)
}

type gatedBudgetReplay struct {
	recoveryLedger
	started chan struct{}
	resume  chan struct{}
}

func (l gatedBudgetReplay) Apply(ctx context.Context, c *UsageBillingCommand) (*UsageBillingApplyResult, error) {
	close(l.started)
	select {
	case <-l.resume:
		return l.recoveryLedger.Apply(ctx, c)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestDailyBudgetConcurrentReplayAndLateReject(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	s, _ := newRecoveryStore(t, ctx, os.Getenv("YMS_TEST_PG"))
	ticket, err := s.Admit(ctx, 15, 42, "codex", "demo")
	require.NoError(t, err)
	c := &UsageBillingCommand{RequestID: "queued", Daily: &aibudget.Charge{Ticket: *ticket, Model: "demo", USD: "2", Input: 100}}
	require.NoError(t, persistDaily(ctx, s, c))
	_, err = s.DB.Exec("UPDATE yms_budget_entries SET lease=now()-interval '1 second';UPDATE yms_budget_pending SET created_at=now()-interval '3 minutes'")
	require.NoError(t, err)
	require.NoError(t, s.RecoverExpired(ctx))

	// Stop worker one after claiming but before acquiring the settlement lock.
	first := gatedBudgetReplay{recoveryLedger{db: s.DB}, make(chan struct{}), make(chan struct{})}
	done := make(chan error, 1)
	go func() { done <- replayDaily(ctx, s, first) }()
	select {
	case <-first.started:
	case err := <-done:
		t.Fatalf("replay returned before applying: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.NoError(t, s.Release(ctx, ticket))
	require.NoError(t, replayDaily(ctx, s, first.recoveryLedger))
	var intact bool
	require.NoError(t, s.DB.QueryRow(`SELECT count(*)=1 FROM yms_budget_pending p JOIN yms_budget_entries e USING(id)
 WHERE e.state='unknown' AND e.lease_expired AND p.claim_id IS NOT NULL AND p.attempts=0`).Scan(&intact))
	require.True(t, intact)
	close(first.resume)
	require.NoError(t, <-done)
	require.NoError(t, s.Release(ctx, ticket))
	require.NoError(t, s.DB.QueryRow(`SELECT spent=14 AND NOT EXISTS(SELECT 1 FROM yms_budget_pending)
 AND NOT EXISTS(SELECT 1 FROM yms_budget_auto_releases)
 AND (SELECT count(*)=1 FROM yms_budget_entries WHERE state='settled' AND cny=14 AND NOT lease_expired)
 FROM yms_budget_daily WHERE uid=15`).Scan(&intact))
	require.True(t, intact)
}

func TestDailyBudgetDrainLockIsolation(t *testing.T) {
	ctx := context.Background()
	s, _ := newRecoveryStore(t, ctx, os.Getenv("YMS_TEST_PG"))
	for _, uid := range []int64{16, 17} {
		tk, err := s.Admit(ctx, uid, 42, "codex", "demo")
		require.NoError(t, err)
		_, err = s.Update(ctx, aibudget.Change{Actor: 1, UID: uid, Mode: "limited", Cap: "30", Reason: "test", Operation: fmt.Sprint(uid)})
		require.ErrorIs(t, err, aibudget.ErrBusy)
		require.NoError(t, s.Release(ctx, tk))
	}
	tx, e := s.DB.Begin()
	require.NoError(t, e)
	defer func() { _ = tx.Rollback() }()
	_, e = tx.Exec("SELECT pg_advisory_xact_lock(hashtextextended('ym-budget:16',0))")
	require.NoError(t, e)
	for range 2 {
		short, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
		e = s.ResumeDrains(short)
		cancel()
		mode, err := s.Policy(ctx, 17)
		require.NoError(t, err)
		require.NoError(t, e)
		require.Equal(t, "limited", mode)
	}
	require.NoError(t, tx.Rollback())
	require.NoError(t, s.ResumeDrains(ctx))
	m, e := s.Policy(ctx, 16)
	require.NoError(t, e)
	require.Equal(t, "limited", m)
}

func TestDailyBudgetMeterReviewFX(t *testing.T) {
	ctx := context.Background()
	s, _ := newRecoveryStore(t, ctx, os.Getenv("YMS_TEST_PG"))
	_, e := s.DB.Exec("delete from yms_budget_day_fx;delete from yms_budget_fx")
	require.NoError(t, e)
	tk, e := s.Admit(ctx, 16, 42, "codex", "demo")
	require.NoError(t, e)
	_, e = (recoveryLedger{db: s.DB}).Apply(ctx, &UsageBillingCommand{Daily: &aibudget.Charge{Ticket: *tk, Model: "demo", MissingUsage: true, USD: "0", Input: 200}})
	require.NoError(t, e)
	var missing bool
	require.ErrorContains(t, s.DB.QueryRow("select yms_budget_meter_review($1,1,'invoice',4,100,0,0,200)", tk.ID).Scan(&missing), "original billing day FX required")
	_, e = s.Update(ctx, aibudget.Change{From: aibudget.Today(), Rate: "7", Actor: 1, Operation: "fxinit", Reason: "test"})
	require.NoError(t, e)
	require.NoError(t, recoverDaily(ctx, s, nil))
	var ok bool
	e = s.DB.QueryRow("select yms_budget_meter_review($1,1,'invoice',4,100,0,0,200)", tk.ID).Scan(&ok)
	require.NoError(t, e)
	require.True(t, ok)
	require.NoError(t, s.DB.QueryRow("select yms_budget_meter_review($1,1,'invoice',4,100,0,0,200)", tk.ID).Scan(&ok))
	require.False(t, ok)
	require.NoError(t, s.DB.QueryRow("select spent=28 from yms_budget_daily where uid=16").Scan(&ok))
	require.True(t, ok)
}

func TestDailyBudgetMeterReviewUsesOriginalDay(t *testing.T) {
	ctx := context.Background()
	s, _ := newRecoveryStore(t, ctx, os.Getenv("YMS_TEST_PG"))
	day := time.Now().In(aibudget.Zone).AddDate(0, 0, -1).Format(time.DateOnly)
	id := uuid.NewString()
	_, err := s.DB.Exec(`INSERT INTO yms_budget_entries(id,uid,day,admitted,key_id,client,requested,model,state,meter_missing)
    VALUES($1,16,$2,now()-interval '1 day',42,'codex','demo','demo','unknown',true)`, id, day)
	require.NoError(t, err)
	review := func() error {
		var ok bool
		err := s.DB.QueryRow("select yms_budget_meter_review($1,1,'invoice',4,100,0,0,200)", id).Scan(&ok)
		if err == nil {
			require.True(t, ok)
		}
		return err
	}
	require.ErrorContains(t, review(), "original billing day FX required")
	_, err = s.DB.Exec("INSERT INTO yms_budget_fx(effective,rate) VALUES($1,6)", day)
	require.NoError(t, err)
	require.NoError(t, review())
	var correct bool
	require.NoError(t, s.DB.QueryRow("SELECT spent=24 FROM yms_budget_daily WHERE uid=16 AND day=$1", day).Scan(&correct))
	require.True(t, correct)
}
