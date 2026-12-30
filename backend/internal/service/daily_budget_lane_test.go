package service_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/aibudget"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/Wei-Shaw/sub2api/internal/testutil"
	"github.com/stretchr/testify/require"
)

func TestDailyBudgetLaneRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s := service.DailyBudgetStoreForTest(t, ctx)
	_, e := s.DB.Exec(`CREATE TABLE usage_billing_dedup(id bigserial primary key,request_id text,api_key_id bigint,request_fingerprint text,unique(request_id,api_key_id)); CREATE TABLE usage_billing_dedup_archive(LIKE usage_billing_dedup INCLUDING ALL);`)
	require.NoError(t, e)
	for i, u := range []int64{16, 16, 15} {
		tk, e := s.Admit(ctx, u, 42, "codex", "demo")
		require.NoError(t, e)
		c := &service.UsageBillingCommand{APIKeyID: 42, UserID: u, RequestID: fmt.Sprintf("cmd-%d", i), Daily: &aibudget.Charge{Ticket: *tk, Model: "demo", USD: "1", Input: 200}}
		require.NoError(t, service.DailyBudgetPersistForTest(ctx, s, c))
		_, e = s.DB.Exec("update yms_budget_pending set created_at=now()-interval '1 minute' * $2 where id=$1", tk.ID, 5-i)
		require.NoError(t, e)
	}
	tx, e := s.DB.Begin()
	require.NoError(t, e)
	defer func() { _ = tx.Rollback() }()
	_, e = tx.Exec("select pg_advisory_xact_lock(hashtextextended('ym-budget:16',0))")
	require.NoError(t, e)
	lanes := service.NewUsageBillingLaneCombiner(testutil.NewUsageBillingRepository(s.DB))
	defer lanes.Stop()
	require.NoError(t, service.DailyBudgetRecoveryForTest(ctx, s, lanes))
	var ok bool
	require.NoError(t, s.DB.QueryRow(`SELECT count(*)=2 AND bool_and(attempts=0 AND retry_after IS NULL AND claim_id IS NULL)
 AND (SELECT spent=7 FROM yms_budget_daily WHERE uid=15)
 FROM yms_budget_pending`).Scan(&ok))
	require.True(t, ok)
	require.Equal(t, uint64(1), lanes.Stats().SingleApplies)
	require.NoError(t, tx.Rollback())
	require.NoError(t, service.DailyBudgetRecoveryForTest(ctx, s, lanes))
	require.NoError(t, s.DB.QueryRow("SELECT spent=14 AND NOT EXISTS(SELECT 1 FROM yms_budget_pending) FROM yms_budget_daily WHERE uid=16").Scan(&ok))
	require.True(t, ok)
}
