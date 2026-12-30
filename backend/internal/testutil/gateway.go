package testutil

import (
	"database/sql"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/repository"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

// NewUsageBillingRepository keeps gateway and lane tests on the real SQL ledger.
func NewUsageBillingRepository(db *sql.DB) service.UsageBillingBatchRepository {
	return repository.NewUsageBillingRepository(nil, db)
}

// NewHTTPUpstream exercises the same transport as the gateway against a test server.
func NewHTTPUpstream(cfg *config.Config) service.HTTPUpstream {
	return repository.NewHTTPUpstream(cfg)
}
