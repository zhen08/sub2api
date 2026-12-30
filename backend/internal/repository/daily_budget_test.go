package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/aibudget"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/google/uuid"
	_ "github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDailyBudgetAtomicClaim(t *testing.T) {
	dsn := os.Getenv("YMS_TEST_PG")
	if dsn == "" {
		t.Skip("set YMS_TEST_PG to a disposable PostgreSQL database")
	}
	ctx := context.Background()
	db, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	defer func() { assert.NoError(t, db.Close()) }()
	schema := "budget_repo_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	_, err = db.Exec("CREATE SCHEMA " + schema)
	require.NoError(t, err)
	defer func() {
		_, err := db.Exec("DROP SCHEMA " + schema + " CASCADE")
		assert.NoError(t, err)
	}()
	isolated, err := sql.Open("postgres", dsn+"&search_path="+schema)
	require.NoError(t, err)
	defer func() { assert.NoError(t, isolated.Close()) }()
	mig, err := os.ReadFile("../../migrations/253_yunmostar_budget.sql")
	require.NoError(t, err)
	_, err = isolated.Exec(string(mig) + `
 CREATE TABLE usage_billing_dedup(id bigserial primary key,request_id text,api_key_id bigint,request_fingerprint text,unique(request_id,api_key_id));
 CREATE TABLE usage_billing_dedup_archive(LIKE usage_billing_dedup INCLUDING ALL);`)
	require.NoError(t, err)
	store := &aibudget.Store{DB: isolated, Priced: func(string) bool { return true }}
	_, err = store.Update(ctx, aibudget.Change{Actor: 1, Operation: "fx", Reason: "test", From: aibudget.Today(), Rate: "7"})
	require.NoError(t, err)
	_, err = store.Update(ctx, aibudget.Change{Actor: 1, Operation: "policy", Reason: "test", UID: 9, Cap: "30", Mode: "limited"})
	require.NoError(t, err)
	repo := NewUsageBillingRepository(nil, isolated)
	next := func(usd string) *service.UsageBillingCommand {
		ticket, e := store.Admit(ctx, 9, 8, "codex", "model")
		require.NoError(t, e)
		return &service.UsageBillingCommand{Daily: &aibudget.Charge{Ticket: *ticket, USD: usd, Model: "model"}, UserID: 7, APIKeyID: 8, RequestID: uuid.NewString()}
	}
	first := next("0.1234567890")
	_, err = repo.Apply(ctx, first)
	require.NoError(t, err)
	var spent string
	read := func() string {
		require.NoError(t, isolated.QueryRow("SELECT spent::text FROM yms_budget_daily WHERE uid=9").Scan(&spent))
		return spent
	}
	require.Equal(t, "0.8641975230000000", read())
	for _, batch := range []bool{true, false} {
		dup := next("0.1234567890")
		dup.RequestID = first.RequestID
		if batch {
			_, err = repo.ApplyBatch(ctx, []*service.UsageBillingCommand{dup})
		} else {
			_, err = repo.Apply(ctx, dup)
		}
		require.NoError(t, err)
		var n int
		require.NoError(t, isolated.QueryRow("SELECT count(*) FROM yms_budget_entries WHERE id=$1", dup.Daily.ID).Scan(&n))
		require.Zero(t, n)
	}
	_, err = isolated.Exec("INSERT INTO usage_billing_dedup_archive SELECT * FROM usage_billing_dedup;DELETE FROM usage_billing_dedup")
	require.NoError(t, err)
	archived := next("0.1234567890")
	archived.RequestID = first.RequestID
	res, err := repo.Apply(ctx, archived)
	require.NoError(t, err)
	require.False(t, res.Applied)
	var pending int
	require.NoError(t, isolated.QueryRow("SELECT (SELECT count(*) FROM usage_billing_dedup)+(SELECT count(*) FROM yms_budget_entries WHERE state='held')").Scan(&pending))
	require.Zero(t, pending)
	second, third := next("3.5"), next("0")
	batch := []*service.UsageBillingCommand{first, second, third}
	_, err = repo.ApplyBatch(ctx, batch)
	require.NoError(t, err)
	_, err = repo.ApplyBatch(ctx, batch)
	require.NoError(t, err)
	require.Equal(t, "25.3641975230000000", read())
	var levels, count int
	require.NoError(t, isolated.QueryRow("SELECT count(*),max(levels) FROM yms_budget_events").Scan(&count, &levels))
	require.Equal(t, 1, count)
	require.Equal(t, 3, levels)
	broken := next("invalid")
	_, err = repo.Apply(ctx, broken)
	require.Error(t, err)
	broken.Daily.USD = "1"
	_, err = repo.Apply(ctx, broken)
	require.NoError(t, err)
	require.Equal(t, "32.3641975230000000", read())

	_, err = isolated.Exec(`CREATE TABLE users(id bigint PRIMARY KEY,source text,source_id text,email text,deleted_at timestamptz);
 INSERT INTO users(id,source,source_id,email) VALUES(7,'yunmostar','7','dummy@example.invalid');
 CREATE TABLE api_keys(id bigint PRIMARY KEY,user_id bigint,status text default 'active',usage_5h numeric default 0,usage_1d numeric default 0,usage_7d numeric default 0,window_5h_start timestamptz,window_1d_start timestamptz,window_7d_start timestamptz,updated_at timestamptz,deleted_at timestamptz);
 INSERT INTO api_keys(id,user_id) VALUES(8,7);`)
	require.NoError(t, err)
	testDailyLockOrder(t, isolated, store, repo)
	t.Run("missing_meter_replay", func(t *testing.T) {
		// Simulate a commit followed by process loss before pending cleanup.
		ticket, e := store.Admit(ctx, 17, 8, "codex", "model")
		require.NoError(t, e)
		cmd := &service.UsageBillingCommand{RequestID: uuid.NewString(), UserID: 7, APIKeyID: 8, Daily: &aibudget.Charge{Ticket: *ticket, Model: "model", USD: "0", MissingUsage: true}}
		raw, e := json.Marshal(cmd)
		require.NoError(t, e)
		_, e = isolated.Exec("INSERT INTO yms_budget_pending(id,command) VALUES($1,$2)", ticket.ID, string(raw))
		require.NoError(t, e)
		res, e := repo.Apply(ctx, cmd)
		require.NoError(t, e)
		require.True(t, res.Applied)
		var replay service.UsageBillingCommand
		require.NoError(t, json.Unmarshal(raw, &replay))
		res, e = repo.Apply(ctx, &replay)
		require.NoError(t, e)
		require.False(t, res.Applied)
		outcomes, e := repo.ApplyBatch(ctx, []*service.UsageBillingCommand{&replay})
		require.NoError(t, e)
		require.NoError(t, outcomes[0].Err)
		require.False(t, outcomes[0].Result.Applied)
		var ok bool
		require.NoError(t, isolated.QueryRow("SELECT yms_budget_meter_review($1,7,'invoice',1,1,0,0,1)", ticket.ID).Scan(&ok))
		require.False(t, ok, "must not settle over a pending command")
		_, e = isolated.Exec("DELETE FROM yms_budget_pending WHERE id=$1", ticket.ID)
		require.NoError(t, e)
		require.NoError(t, isolated.QueryRow(`SELECT state='unknown' AND meter_missing AND cny IS NULL AND yms_budget_unposted(uid,day)
 AND (SELECT calls=1 AND unresolved=1 FROM yms_budget_rollup WHERE uid=17)
 FROM yms_budget_entries WHERE id=$1`, ticket.ID).Scan(&ok))
		require.True(t, ok)
	})
}
func testDailyLockOrder(t *testing.T, db *sql.DB, s *aibudget.Store, repo service.UsageBillingRepository) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cmd := func(uid int64, rid string) *service.UsageBillingCommand {
		tk, e := s.Admit(ctx, uid, 8, "codex", "demo")
		require.NoError(t, e)
		return &service.UsageBillingCommand{RequestID: rid, APIKeyID: 8, UserID: uid, Daily: &aibudget.Charge{Ticket: *tk, USD: "1", Model: "demo"}}
	}
	c := cmd(7, "lock")
	c.APIKeyRateLimitCost = 1
	guard, e := db.BeginTx(ctx, nil)
	require.NoError(t, e)
	defer func() {
		if err := guard.Rollback(); !errors.Is(err, sql.ErrTxDone) {
			assert.NoError(t, err)
		}
	}()
	_, e = guard.Exec("SELECT id FROM users WHERE id=7 FOR UPDATE")
	require.NoError(t, e)
	done := make(chan error, 2)
	disable := true
	go func() {
		_, e := s.Update(ctx, aibudget.Change{Actor: 7, UID: 7, Disabled: &disable, Operation: "disable", Reason: "test"})
		done <- e
	}()
	wait := func(granted bool) {
		require.EventuallyWithT(t, func(check *assert.CollectT) {
			var ok bool
			err := db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM pg_locks WHERE locktype='advisory' AND granted=$1 AND classid::bigint=(hashtextextended('ym-budget:7',0)>>32 & 4294967295))", granted).Scan(&ok)
			if assert.NoError(check, err) {
				assert.True(check, ok, "waiting for advisory lock granted=%t", granted)
			}
		}, 4*time.Second, time.Millisecond*10)
	}
	wait(true)
	go func() { _, e := repo.Apply(ctx, c); done <- e }()
	wait(false)
	require.NoError(t, guard.Rollback())

	for i := 0; i < 2; i++ {
		require.NoError(t, <-done)
	}
}
