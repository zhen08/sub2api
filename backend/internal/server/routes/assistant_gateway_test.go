package routes

import (
	"database/sql"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/assistantwire"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/handler"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	_ "github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

func TestAssistantBootstrap(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db, err := sql.Open("postgres", "host=/nonexistent dbname=isolated")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	t.Setenv("YMS_ASSISTANT_SERVICE_SHA256", strings.Repeat("a", 64))
	t.Setenv("YMS_ASSISTANT_ROUTES", `{"kimi-k3.1-pro":{"platform":"kimi","key_id":1,"account_id":2,"group_id":3,"url":"https://model.invalid/v1/chat/completions"}}`)
	for _, tt := range []struct {
		name, mode, budget, enabled string
		active                      bool
	}{
		{"simple", config.RunModeSimple, "true", "true", true},
		{"no budget", config.RunModeSimple, "false", "true", false},
		{"disabled", config.RunModeSimple, "true", "", false},
		{"standard", config.RunModeStandard, "true", "true", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("YMS_AI_BUDGET_ENABLED", tt.budget)
			t.Setenv("YMS_ASSISTANT_ENABLED", tt.enabled)
			cfg := &config.Config{RunMode: tt.mode}
			key := &service.APIKey{ID: 1, Key: "existing", UserID: 2, Status: service.StatusActive, User: &service.User{ID: 2, Status: service.StatusActive, Balance: 10}}
			api := service.ProvideAPIKeyService(db, service.NewBillingService(cfg, nil), nil, &videoRouteAPIKeyRepo{keys: map[string]*service.APIKey{
				"existing":  key,
				"dedicated": {ID: 4, Key: "dedicated", UserID: key.UserID, User: key.User, Status: service.StatusActive, Tags: []string{assistantwire.KeyTag}},
			}}, nil, nil, nil, nil, nil, cfg, nil, nil)
			auth := middleware.NewAPIKeyAuthMiddleware(api, nil, cfg)
			r := gin.New()
			h := &handler.Handlers{Gateway: &handler.GatewayHandler{}, OpenAIGateway: &handler.OpenAIGatewayHandler{}}
			RegisterGatewayRoutes(r, h, auth, nil, api, nil, nil, nil, nil, cfg)
			for _, route := range r.Routes() {
				require.False(t, strings.HasPrefix(route.Path, assistantwire.Prefix))
			}
			private := NewAssistantGateway(cfg, h, auth, api, nil)
			require.Equal(t, tt.active, private != nil)
			if private != nil {
				var registered []string
				for _, route := range private.router.Routes() {
					registered = append(registered, route.Method+" "+route.Path)
				}
				require.ElementsMatch(t, []string{"POST " + assistantwire.ChatPath, "GET " + assistantwire.Prefix + "/sends/:sendID", "POST " + assistantwire.Prefix + "/sends/:sendID/seal"}, registered)
				t.Setenv("YMS_ASSISTANT_TLS_ADDR", "0.0.0.0:443")
				_, err := private.ListenTLS()
				require.ErrorIs(t, err, assistantwire.ErrDenied)
			}
			for _, check := range []gin.HandlerFunc{gin.HandlerFunc(auth), middleware.APIKeyAuthGoogle(api, cfg)} {
				probe := gin.New()
				probe.GET("/v1/sub2api/billing", check, func(c *gin.Context) { c.Status(204) })
				for token, status := range map[string]int{"existing": 204, "dedicated": 403} {
					req := httptest.NewRequest(http.MethodGet, "/v1/sub2api/billing", nil)
					req.Header.Set("Authorization", "Bearer "+token)
					w := httptest.NewRecorder()
					probe.ServeHTTP(w, req)
					require.Equal(t, status, w.Code, "ordinary authentication must be independent of the private listener")
				}
			}
		})
	}
}
