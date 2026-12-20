//go:build unit

package service_test

import (
	"database/sql"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/repository"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

func TestDailyBudgetNativeLedger(t *testing.T) {
	service.CheckNativeBudgetForTest(t, func(db *sql.DB) service.UsageBillingRepository { return repository.NewUsageBillingRepository(nil, db) })
}
