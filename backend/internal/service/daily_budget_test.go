package service

import (
	"context"
	"github.com/Wei-Shaw/sub2api/internal/aibudget"
	"github.com/stretchr/testify/require"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
)

func TestDailyBudgetIndependentOfWallet(t *testing.T) {
	for _, skip := range []bool{true, false} {
		k := &APIKey{ID: 2, Ticket: &aibudget.Ticket{UID: 3, ID: "ticket"}, RateLimit1d: 8}
		p := &postUsageBillingParams{APIKey: k, User: &User{ID: 1}, Account: &Account{ID: 4}, Cost: &CostBreakdown{ActualCost: 0.123456789}, SimpleModeKeyRateLimitOnly: true, SkipSimpleWindow: skip}
		c := buildUsageBillingCommand("id", &UsageLog{Model: "demo", ActualCost: 0.123456789, InputTokens: 2, CacheReadTokens: 3, CacheCreationTokens: 4}, p)
		if c.Daily.USD != "0.1234567890" || c.Daily.Read != 3 || c.Daily.Input != 2 || c.BalanceCost != 0 || c.SubscriptionCost != 0 || c.APIKeyQuotaCost != 0 || c.AccountQuotaCost != 0 || (c.APIKeyRateLimitCost == 0) != skip {
			t.Fatalf("unexpected costs %+v", c)
		}
	}
}

func TestDailyBudgetFinalPriceBeforeDispatch(t *testing.T) {
	settings := NewSettingService(&userModelPolicyRepo{values: map[string]string{}}, nil)
	upstream := &policyCaptureUpstream{}
	svc := &OpenAIGatewayService{settingService: settings, httpUpstream: upstream, billingService: &BillingService{}}
	svc.resolver = NewModelPricingResolver(nil, svc.billingService)
	ctx := WithDailyBudget(WithOpenAIUserModelPolicy(context.Background(), 17, nil))
	_, err := settings.SetUserOpenAIModelPolicy(ctx, 17, "luna")
	require.NoError(t, err)
	key := &APIKey{ID: 1, Group: &Group{ID: 5}, Ticket: &aibudget.Ticket{ID: "test", Requested: "gpt-6-astra", Held: true, FX: 1}}
	slot, ok := ctx.Value(budgetMarker{}).(*atomic.Pointer[dailyAttempt])
	require.True(t, ok)
	require.NotNil(t, slot)
	slot.Store(&dailyAttempt{limitedKey: key})
	send := func() error {
		req, e := http.NewRequestWithContext(ctx, "POST", "https://stub/v1/responses", strings.NewReader(`{"model":"gpt-6-astra"}`))
		require.NoError(t, e)
		_, e = svc.doOpenAIUpstream(req, "", &Account{ID: 1, Platform: PlatformOpenAI, Type: AccountTypeAPIKey})
		return e
	}
	require.ErrorIs(t, send(), aibudget.ErrPrice)
	require.Empty(t, upstream.models)
	zero := 0.0
	key.Group.ModelPricing = []ChannelModelPricing{{Models: []string{"gpt-6-luna"}, BillingMode: BillingModeToken, InputPrice: &zero, OutputPrice: &zero}}
	require.ErrorIs(t, send(), aibudget.ErrPrice)
	require.Empty(t, upstream.models)
	key.Group.ModelPricing[0].Models = []string{"gpt-6-astra"}
	require.NoError(t, send())
	require.Equal(t, []string{"gpt-6-luna"}, upstream.models)
	cmd := buildUsageBillingCommand("free", &UsageLog{Model: "gpt-6-luna", InputTokens: 20}, &postUsageBillingParams{APIKey: key, Account: &Account{}, User: &User{}, Cost: &CostBreakdown{}, SimpleModeKeyRateLimitOnly: true})
	require.Equal(t, "gpt-6-astra", cmd.Daily.Model)
	require.False(t, cmd.Daily.Unpriced)
	require.False(t, cmd.Daily.MissingUsage)
	for _, mode := range []string{"", string(BillingModeToken), string(BillingModePerRequest), "image"} {
		bill := buildUsageBillingCommand("meter", &UsageLog{Model: "demo"}, &postUsageBillingParams{APIKey: key, Account: &Account{}, User: &User{}, Cost: &CostBreakdown{BillingMode: mode}, SimpleModeKeyRateLimitOnly: true})
		require.Equal(t, mode == "" || mode == string(BillingModeToken), bill.Daily.MissingUsage, mode)
	}
}

func TestDailyBudgetNativeCounters(t *testing.T) {
	for _, tc := range []struct {
		raw        string
		incomplete bool
	}{
		{`{"usage":{"input_tokens":1,"output_tokens":0}}`, false},
		{`{"usage":{"input_tokens":1,"output_tokens":0},"content":[{"text":"answer"}]}`, true},
		{`{"usage":{"prompt_tokens":10,"cache_read_input_tokens":3,"output_tokens":2}}`, false},
		{`{"usage":{"output_tokens":10}}`, true},
		{`{"usage":{"input_tokens":1,"output_tokens":null}}`, true},
	} {
		require.Equal(t, tc.incomplete, parseClaudeUsageFromResponseBody([]byte(tc.raw)).incompleteMeter, tc.raw)
	}
	for _, tc := range []struct {
		raw        string
		incomplete bool
	}{
		{`{"usageMetadata":{"promptTokenCount":10,"cachedContentTokenCount":3,"thoughtsTokenCount":4,"candidatesTokenCount":2,"totalTokenCount":16}}`, false},
		{`{"usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":2,"totalTokenCount":13}}`, true},
		{`{"usageMetadata":{"promptTokenCount":10,"cachedContentTokenCount":11,"candidatesTokenCount":2}}`, true},
		{`{"usageMetadata":{"promptTokenCount":1,"candidatesTokenCount":0},"candidates":[{"content":{"parts":[{"text":"answer"}]}}]}`, true},
		{`{"usageMetadata":{"promptTokenCount":10},"promptFeedback":{"blockReason":"SAFETY"}}`, false},
	} {
		require.Equal(t, tc.incomplete, extractGeminiUsage([]byte(tc.raw)).incompleteMeter, tc.raw)
	}
	var a, g ClaudeUsage
	parseSSEUsagePassthrough(`{"type":"message_start","message":{"usage":{"input_tokens":10,"output_tokens":1}}}`, &a)
	parseSSEUsagePassthrough(`{"type":"content_block_delta","delta":{"text":"answer"}}`, &a)
	require.True(t, a.incompleteMeter)
	require.True(t, claudeUsageToOpenAIUsage(&a).incompleteMeter)
	parseSSEUsagePassthrough(`{"type":"message_delta","usage":{"output_tokens":5}}`, &a)
	require.False(t, a.incompleteMeter)
	var meterCounters geminiUsageCounters
	g.observeGeminiFrame(&meterCounters, []byte(`{"usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":1}}`))
	g.observeGeminiFrame(&meterCounters, []byte(`{"candidates":[{"finishReason":"STOP","content":{"parts":[{"text":"answer"}]}}]}`))
	require.True(t, g.incompleteMeter)
	g.observeGeminiFrame(&meterCounters, []byte(`{"usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":5,"totalTokenCount":15}}`))
	require.False(t, g.incompleteMeter)
}

func TestDailyBudgetGeminiCorrectionAfterNewContentNeedsFreshOutputCount(t *testing.T) {
	var counters geminiUsageCounters
	var usage ClaudeUsage
	usage.observeGeminiFrame(&counters, []byte(`{"usageMetadata":{"promptTokenCount":13,"candidatesTokenCount":4}}`))
	usage.observeGeminiFrame(&counters, []byte(`{"candidates":[{"content":{"parts":[{"text":"more"}]}}]}`))
	usage.observeGeminiFrame(&counters, []byte(`{"candidates":[{"finishReason":"STOP"}],"usageMetadata":{"cachedContentTokenCount":3}}`))
	require.True(t, usage.incompleteMeter)
	usage.observeGeminiFrame(&counters, []byte(`{"usage_metadata":{"candidates_token_count":9,"total_token_count":22}}`))
	require.False(t, usage.incompleteMeter)
	require.Equal(t, 10, usage.InputTokens)
	require.Equal(t, 9, usage.OutputTokens)
}
