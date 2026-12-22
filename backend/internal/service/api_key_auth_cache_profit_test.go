package service

// 投影漏列回归（service 半程）：认证快照 build → L2 JSON 序列化
// → 反序列化 → 还原 apiKey.Group → 请求 ctx → 利润门解析，全链路保真。
// repository 半程（真实 GetByKeyForAuth 投影）见
// internal/repository/api_key_repo_profit_projection_integration_test.go。

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/stretchr/testify/require"
)

func profitAuthTestAPIKey() *APIKey {
	groupID := int64(50)
	price8K := 0.3402
	return &APIKey{
		ID:      82,
		UserID:  40,
		GroupID: &groupID,
		Name:    "profit-auth-roundtrip",
		Status:  StatusActive,
		User: &User{
			ID:                   40,
			Email:                "profit@test.local",
			Status:               StatusActive,
			Concurrency:          5,
			RestrictPublicGroups: true,
		},
		Group: &Group{
			ID:                   groupID,
			Name:                 "VIP-roundtrip",
			Platform:             PlatformOpenAI,
			Status:               StatusActive,
			Hydrated:             true,
			RateMultiplier:       0.06,
			SubscriptionType:     SubscriptionTypeStandard,
			PeakRateEnabled:      false,
			ProfitControlEnabled: true,
			ProfitMinMargin:      0.2,
			ProfitSafetyBuffer:   0.05,
			ImagePrice8K:         &price8K,
		},
	}
}

// 快照构建 → L2 JSON 往返 → 还原 → 装门：利润字段必须全程保真，阈值与
// 计费同源（0.06 × (1−0.25) = 0.045）。
func TestAPIKeyAuthSnapshotProfitControlRoundtrip(t *testing.T) {
	svc := &APIKeyService{}
	apiKey := profitAuthTestAPIKey()
	apiKey.Permissions = []string{"gateway"}
	apiKey.Group.ModelAllowlist = GroupModelAllowlist{Enabled: true, Models: []string{"gpt-5.4"}}
	apiKey.Group.ImageCountBilling = true
	apiKey.Group.RequirePrivacySet = true
	apiKey.Group.ForceOpenAIUltrafast = true

	apiKey.Source, apiKey.SourceID = "yunmostar", "key-37"
	apiKey.User.Source, apiKey.User.SourceID = "yunmostar", "37"
	snapshot := svc.snapshotFromAPIKey(context.Background(), apiKey)
	require.NotNil(t, snapshot)
	require.Equal(t, apiKeyAuthSnapshotVersion, snapshot.Version)
	require.Equal(t, 31, snapshot.Version, "v31 includes budget ownership and 8K pricing")

	// 模拟 L2 缓存的完整 JSON 往返（与 apiKeyCache.SetAuthCache/GetAuthCache 同构）。
	payload, err := json.Marshal(&APIKeyAuthCacheEntry{Snapshot: snapshot})
	require.NoError(t, err)
	var restored APIKeyAuthCacheEntry
	require.NoError(t, json.Unmarshal(payload, &restored))

	materialized, used, err := svc.applyAuthCacheEntry(apiKey.Key, &restored)
	require.NoError(t, err)
	require.True(t, used)
	require.Equal(t, apiKey.SourceID, materialized.SourceID)
	require.Equal(t, apiKey.User.SourceID, materialized.User.SourceID)
	require.NotNil(t, materialized.Group)
	require.Equal(t, apiKey.Permissions, materialized.Permissions)
	require.Equal(t, apiKey.Group.ModelAllowlist, materialized.Group.ModelAllowlist)
	require.True(t, materialized.Group.ImageCountBilling)
	require.True(t, materialized.Group.RequirePrivacySet)
	require.True(t, materialized.Group.ForceOpenAIUltrafast)
	require.True(t, materialized.User.RestrictPublicGroups)
	require.True(t, materialized.Group.Hydrated)
	require.True(t, materialized.Group.ProfitControlEnabled)
	require.InDelta(t, 0.2, materialized.Group.ProfitMinMargin, 1e-12)
	require.InDelta(t, 0.05, materialized.Group.ProfitSafetyBuffer, 1e-12)
	require.InDelta(t, 0.06, materialized.Group.RateMultiplier, 1e-12)
	require.NotNil(t, materialized.Group.ImagePrice8K)
	require.InDelta(t, 0.3402, *materialized.Group.ImagePrice8K, 1e-12)

	// 中间件语义：materialized.Group 进请求 ctx → 门必须按快照配置装上。
	ctx := context.WithValue(context.Background(), ctxkey.Group, materialized.Group)
	gwSvc := &OpenAIGatewayService{}
	gate := gwSvc.resolveOpenAIProfitControlGate(ctx, materialized.GroupID)
	require.NotNil(t, gate, "还原后的认证分组必须能装门（投影漏列时本断言最先失败）")
	require.InDelta(t, 0.06*(1-0.25), gate.threshold, 1e-12)
}

// Reject older local and upstream schemas that lack merged authorization,
// billing, RPM override, privacy, or Ultra Fast fields.
func TestAPIKeyAuthSnapshotOldVersionEvicted(t *testing.T) {
	for _, version := range []int{21, 22, 23, 24, 25, 26, 27, 28, 29, 30} {
		svc := &APIKeyService{}
		snapshot := svc.snapshotFromAPIKey(context.Background(), profitAuthTestAPIKey())
		require.NotNil(t, snapshot)
		snapshot.Version = version

		materialized, used, err := svc.applyAuthCacheEntry("sk-old", &APIKeyAuthCacheEntry{Snapshot: snapshot})
		require.NoError(t, err)
		require.False(t, used, "snapshot version %d must be evicted and rebuilt", version)
		require.Nil(t, materialized)
	}
}
