package service

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/pkg/openai"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestOpenAIUserModelPolicyAstraCoverage(t *testing.T) {
	for _, model := range openai.DefaultModelIDs() {
		if strings.HasSuffix(model, "-astra") {
			require.Equal(t, "gpt-6.2-sol", clampUserOpenAIModel("sol", model), model)
			require.Equal(t, "gpt-6.1-terra", clampUserOpenAIModel("terra", model), model)
			require.Equal(t, "gpt-6-luna", clampUserOpenAIModel("luna", model), model)
		}
	}
}

func TestOpenAIUserModelPolicyAstra63HTTP(t *testing.T) {
	const astra = "gpt-6.3-astra"
	for _, tc := range []struct{ level, want string }{
		{"original", astra}, {"full", astra}, {"sol", "gpt-6.2-sol"}, {"terra", "gpt-6.1-terra"}, {"luna", "gpt-6-luna"},
	} {
		t.Run(tc.level, func(t *testing.T) {
			settings := NewSettingService(&userModelPolicyRepo{values: map[string]string{}}, nil)
			upstream := &policyCaptureUpstream{}
			svc := &OpenAIGatewayService{settingService: settings, httpUpstream: upstream}
			identity := WithOpenAIUserModelPolicy(context.Background(), 17, nil)
			if tc.level != "original" {
				_, err := settings.SetUserOpenAIModelPolicy(identity, 17, tc.level)
				require.NoError(t, err)
			}
			for _, alias := range []string{astra, "openai/gpt-6.3-astra-2026-12-11", "GPT_6.3_ASTRA", "gpt-6.3-astra-openai-compact", "openai/gpt-6.3-astra-max"} {
				want := tc.want
				if tc.level == "original" {
					want = alias
				}
				mapping, err := svc.ResolveUserOpenAIChannelMapping(identity, nil, alias)
				require.NoError(t, err)
				require.Equal(t, want, mapping.MappedModel, alias)
			}
			for _, path := range []string{"responses", "responses/compact", "chat/completions", "messages"} {
				c, _ := gin.CreateTestContext(httptest.NewRecorder())
				ctx, finish := beginUserModelDispatch(identity, c)
				req, err := http.NewRequestWithContext(ctx, "POST", "https://stub/v1/"+path, bytes.NewBufferString(`{"model":"gpt-6.3-astra"}`))
				require.NoError(t, err)
				resp, finalBody, finalModel, err := svc.doOpenAIUpstreamFinalized(req, "", &Account{ID: 1, Platform: PlatformOpenAI, Type: AccountTypeAPIKey})
				require.NoError(t, err)
				require.NoError(t, resp.Body.Close())
				require.Equal(t, tc.want, upstream.models[len(upstream.models)-1], path)
				require.Equal(t, tc.want, finalModel)
				require.JSONEq(t, `{"model":"`+tc.want+`"}`, string(finalBody))
				// Re-reading the body for audit or retry must see the dispatched model.
				replay, err := req.GetBody()
				require.NoError(t, err)
				captured, err := io.ReadAll(replay)
				require.NoError(t, err)
				require.NoError(t, replay.Close())
				require.Equal(t, finalBody, captured)
				result := &OpenAIForwardResult{Model: astra, BillingModel: astra}
				finish(result)
				if tc.want != astra {
					require.Equal(t, tc.want, result.UpstreamModel)
					require.Equal(t, tc.want, result.BillingModel)
					require.Equal(t, tc.want, result.UserPolicyBillingModel)
					require.Equal(t, tc.want, c.MustGet(OpsUpstreamModelKey))
				}
			}
		})
	}
}
