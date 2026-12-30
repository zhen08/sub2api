//go:build unit

package service_test

import (
	"database/sql"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/Wei-Shaw/sub2api/internal/testutil"
)

func TestDailyBudgetNativeLedger(t *testing.T) {
	service.CheckNativeBudgetForTest(t, func(db *sql.DB) service.UsageBillingRepository { return testutil.NewUsageBillingRepository(db) })
}
