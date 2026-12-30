//go:build unit

package service

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/assistantwire"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func assistantSchedulingContext(t *testing.T, model, platform string) context.Context {
	t.Helper()
	token := strings.Repeat("a", 40)
	t.Setenv("YMS_ASSISTANT_ENABLED", "true")
	t.Setenv("YMS_ASSISTANT_SERVICE_SHA256", fmt.Sprintf("%x", sha256.Sum256([]byte(token))))
	t.Setenv("YMS_ASSISTANT_ROUTES", fmt.Sprintf(`{"%s":{"key_id":1,"group_id":2,"account_id":3,"platform":"%s","url":"https://model.invalid/v1/chat/completions","free":%t}}`, model, platform, model == assistantwire.SparkModel))
	gate, err := assistantwire.Load()
	require.NoError(t, err)
	req := httptest.NewRequest("POST", "https://gateway.invalid"+assistantwire.ChatPath, nil)
	req.Header.Set("X-Assistant-Service", token)
	req.Header.Set("Authorization", "Bearer synthetic")
	req.Header.Set("X-Assistant-Model", model)
	req.Header.Set("X-Assistant-Send-ID", uuid.NewString())
	req.Header.Set("X-Assistant-Request-Digest", strings.Repeat("a", 64))
	req.Header.Set("X-Assistant-Epoch", "v1")
	req.Header.Set("X-Assistant-Deadline", time.Now().UTC().Add(time.Minute).Format(time.RFC3339Nano))
	ctx, err := gate.Authenticate(req, "")
	require.NoError(t, err)
	return ctx
}

func TestAssistantSharedSimpleScheduling(t *testing.T) {
	defer resetOpenAIAdvancedSchedulerSettingCacheForTest()
	const kimi = "kimi-k3.1-pro"
	for _, mode := range []string{"legacy", "batch", "advanced"} {
		t.Run(mode, func(t *testing.T) {
			for _, tc := range []struct {
				name                string
				model               string
				assistant, only     bool
				group, sticky, want int64
			}{
				{"pin", kimi, true, false, 2, 0, 3},
				{"wrong_sticky", kimi, true, false, 2, 4, 3},
				{"wrong_group", kimi, true, false, 9, 3, 0},
				{"ordinary_shared_kimi", kimi, false, false, 9, 3, 3},
				{"qwen_marked", assistantwire.SparkModel, true, true, 2, 4, 3},
				{"qwen_unmarked", assistantwire.SparkModel, true, false, 2, 3, 0},
				{"ordinary_skip_private_sticky", assistantwire.SparkModel, false, true, 2, 3, 4},
			} {
				t.Run(tc.name, func(t *testing.T) {
					resetOpenAIAdvancedSchedulerSettingCacheForTest()
					platform := PlatformKimi
					if tc.model == assistantwire.SparkModel {
						platform = PlatformOpenAI
					}
					ctx := context.Background()
					if tc.assistant {
						ctx = assistantSchedulingContext(t, tc.model, platform)
					}
					group := int64(2)
					mapping := map[string]any{tc.model: tc.model}
					target := compositePoolTestAccount(3, platform, tc.group, 10, mapping)
					if tc.only {
						target.Extra = map[string]any{"yms_assistant_only": true}
					}
					other := compositePoolTestAccount(4, platform, 9, 0, mapping)
					cache := &compositePoolTestCache{}
					svc := newCompositePoolTestService([]Account{target, other}, cache)
					svc.cfg.RunMode = config.RunModeSimple
					svc.cfg.Gateway.Scheduling.LoadBatchEnabled = mode != "legacy"
					if mode == "advanced" {
						svc.rateLimitService = newOpenAIAdvancedSchedulerRateLimitService("true")
					}
					if tc.sticky != 0 {
						require.NoError(t, svc.BindStickySession(context.Background(), &group, "session", tc.sticky))
					}
					selection, _, err := svc.SelectAccountWithSchedulerForCapability(ctx, &group, "", "session", tc.model, nil,
						OpenAIUpstreamTransportAny, OpenAIEndpointCapabilityChatCompletions, false, false, true, platform)
					defer releaseLegacySchedulerDecisionSelection(selection)
					if tc.assistant {
						bound, _ := cache.binding(group, "openai:session")
						require.Equal(t, tc.sticky, bound, "private scheduling must preserve public sticky bindings")
					}
					if tc.want == 0 {
						require.ErrorIs(t, err, assistantwire.ErrDenied, "scope mismatch is not temporary capacity loss")
						require.Nil(t, selection)
						return
					}
					require.NoError(t, err)
					require.Equal(t, tc.want, selection.Account.ID)
				})
			}
		})
	}
}

func TestAssistantPublicModelCatalog(t *testing.T) {
	group := int64(2)
	private := compositePoolTestAccount(3, PlatformOpenAI, group, 0, map[string]any{assistantwire.SparkModel: assistantwire.SparkModel})
	private.Extra = map[string]any{"yms_assistant_only": true}
	public := compositePoolTestAccount(4, PlatformOpenAI, group, 1, map[string]any{"ordinary": "ordinary"})
	repo := schedulerTestOpenAIAccountRepo{accounts: []Account{private, public}}
	svc := &GatewayService{accountRepo: repo, cfg: &config.Config{RunMode: config.RunModeSimple}}
	require.Equal(t, []string{"ordinary"}, svc.GetAvailableModels(t.Context(), &group, PlatformOpenAI))
	visible, catalog, err := loadCodexGroupCatalogAccounts(t.Context(), repo, group)
	require.NoError(t, err)
	require.Equal(t, []Account{public}, visible)
	require.Equal(t, []Account{public}, catalog)
	require.False(t, isPinnedCodexModelsAccountUsable(&private))
	require.True(t, isPinnedCodexModelsAccountUsable(&public))
	require.Equal(t, CompositeClaimNone, CompositeAccountClaimStrength(&private, assistantwire.SparkModel))
}

func TestAssistantAccountScopeRechecked(t *testing.T) {
	group := int64(2)
	model := assistantwire.SparkModel
	ctx := assistantSchedulingContext(t, model, PlatformOpenAI)
	ordinary := context.Background()
	account := compositePoolTestAccount(3, PlatformOpenAI, group, 0, map[string]any{model: model})
	private := account
	private.Extra = map[string]any{"yms_assistant_only": true}
	svc := newCompositePoolTestService([]Account{private}, &compositePoolTestCache{})
	svc.cfg.RunMode = config.RunModeSimple
	svc.schedulerSnapshot = &SchedulerSnapshotService{cfg: svc.cfg, cache: &openAISnapshotCacheStub{
		snapshotAccounts: []*Account{&account}, accountsByID: map[int64]*Account{account.ID: &private},
	}}
	require.Nil(t, svc.recheckSelectedOpenAIAccountFromDB(ordinary, &account, &group, PlatformOpenAI, model, false, ""))
	require.NotNil(t, svc.recheckSelectedOpenAIAccountFromDB(ctx, &private, &group, PlatformOpenAI, model, false, ""))
	_, err := svc.schedulerSnapshot.hydrateSelectedAccount(ordinary, &group, &account)
	require.ErrorIs(t, err, ErrNoAvailableAccounts)
	require.True(t, previousResponseOwnerPermanentlyUnusable(ordinary, &private))
	require.False(t, (&GatewayService{}).isAccountSchedulableForModelSelection(ordinary, &private, model))
}
