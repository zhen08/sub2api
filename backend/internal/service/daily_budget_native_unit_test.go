//go:build unit

package service

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/aibudget"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

func CheckNativeBudgetForTest(t *testing.T, repo func(*sql.DB) UsageBillingRepository) {
	for _, model := range []string{"claude-sonnet-4", "gemini-3.1-pro"} {
		for _, complete := range []bool{false, true} {
			ctx := context.Background()
			s, _ := newRecoveryStore(t, ctx, os.Getenv("YMS_TEST_PG"))
			_, err := s.DB.Exec("UPDATE yms_budget_policy SET cap=0.10 WHERE uid=15")
			require.NoError(t, err)
			key := &APIKey{ID: 42, Budget: s, Group: &Group{RateMultiplier: 1}}
			svc := newGatewayRecordUsageServiceWithBillingRepoForTest(&openAIRecordUsageLogRepoStub{inserted: true}, repo(s.DB), &openAIRecordUsageUserRepoStub{}, &openAIRecordUsageSubRepoStub{})
			svc.cfg.RunMode = config.RunModeSimple
			s.Priced = NewBillingService(svc.cfg, nil).HasIdentifiedTokenPricing
			require.True(t, s.Priced(model))
			_, err = s.DB.Exec(`CREATE TABLE usage_billing_dedup(id bigserial primary key,request_id text,api_key_id bigint,request_fingerprint text,unique(request_id,api_key_id)); CREATE TABLE usage_billing_dedup_archive(LIKE usage_billing_dedup INCLUDING ALL);`)
			require.NoError(t, err)
			body := strings.Repeat(" hello", 2000)
			var usage *ClaudeUsage
			var account = &Account{ID: 3, Type: AccountTypeAPIKey, Platform: PlatformAnthropic}
			if model == "claude-sonnet-4" {
				out := ""
				if complete {
					out = `,"output_tokens":2000`
				}
				usage = parseClaudeUsageFromResponseBody([]byte(`{"type":"message","content":[{"type":"text","text":"` + body + `"}],"usage":{"input_tokens":100` + out + `}}`))
			} else {
				account.Platform = PlatformGemini
				out := ""
				if complete {
					out = `,"candidatesTokenCount":2000`
				}
				usage = extractGeminiUsage([]byte(`{"candidates":[{"content":{"parts":[{"text":"` + body + `"}]}}],"usageMetadata":{"promptTokenCount":100,"totalTokenCount":2100` + out + `}}`))
			}
			require.NotNil(t, usage)
			require.Equal(t, !complete, usage.incompleteMeter)
			for i := 0; i < 3; i++ {
				tk, e := s.Admit(ctx, 15, 42, "codex", model)
				if i > 0 {
					if complete {
						require.ErrorIs(t, e, aibudget.ErrExceeded)
					} else {
						require.ErrorIs(t, e, aibudget.ErrBusy)
					}
					continue
				}
				require.NoError(t, e)
				key.Ticket = tk
				require.NoError(t, svc.RecordUsage(ctx, &RecordUsageInput{Result: &ForwardResult{RequestID: fmt.Sprintf("probe-%d", i), Model: model, Usage: *usage}, APIKey: key, User: &User{ID: 2}, Account: account}))
			}
			var count, paid, missing int
			require.NoError(t, s.DB.QueryRow(`select count(*), count(*) filter(where state='settled' and cny>0.10 and output=2000), count(*) filter(where state='unknown' and meter_missing and cny is null) from yms_budget_entries`).Scan(&count, &paid, &missing))
			require.Equal(t, 1, count)
			if complete {
				require.Equal(t, 1, paid)
			} else {
				require.Equal(t, 1, missing)
			}
		}
	}
}
