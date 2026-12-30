package middleware

import (
	"database/sql"
	"github.com/Wei-Shaw/sub2api/internal/aibudget"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	_ "github.com/lib/pq"
	"github.com/stretchr/testify/require"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

func TestBudgetPlatform(t *testing.T) {
	for _, path := range []string{"/v1/responses", "/responses", "/backend-api/codex/responses", "/openai/v1/responses"} {
		for _, verb := range []string{"POST", "GET"} {
			if budgetPlatform(verb, path) != service.PlatformOpenAI {
				t.Errorf("%s %s", verb, path)
			}
		}
	}
	for _, p := range []string{"/responses/compact", "/v1/responses/compact", "/openai/v1/responses/compact", "/backend-api/codex/responses/compact"} {
		if budgetPlatform("POST", p) != service.PlatformOpenAI || budgetPlatform("GET", p) != "" {
			t.Error(p)
		}
	}
	for _, p := range []string{"/v1/responses/other", "/v1/messages/count_tokens", "/v1/embeddings", "/v1/completions", "/v1/live", "/v1/images/generations", "/v1beta/models/x:countTokens", "/backend-api/codex/realtime/calls", "/new"} {
		if budgetPlatform("POST", p) != "" {
			t.Error(p)
		}
	}
}

func TestDailyBudgetManifestExceptions(t *testing.T) {
	dsn := os.Getenv("YMS_TEST_PG")
	if dsn == "" {
		t.Skip("isolated PostgreSQL required")
	}
	db, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	db.SetMaxOpenConns(1)
	_, err = db.Exec("CREATE TEMP TABLE yms_budget_policy(uid bigint,mode text,disabled boolean,draining text)")
	require.NoError(t, err)
	key := &service.APIKey{User: &service.User{Source: service.YunMoStarSource, SourceID: "5"}}
	for _, mode := range []string{"limited", "paused", "draining", "unlimited", "disabled"} {
		_, err = db.Exec("DELETE FROM yms_budget_policy")
		require.NoError(t, err)
		_, err = db.Exec("INSERT INTO yms_budget_policy SELECT 5,$1,$1='disabled',CASE WHEN $1='draining' THEN 'busy' END", mode)
		require.NoError(t, err)
		for _, path := range []string{"/v1/models?format=codex", "/models?client_version=0.1", "/api/v1/models?format=codex", "/backend-api/codex/models"} {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest("GET", path, nil)
			_, ok := attachBudget(c, &aibudget.Store{DB: db}, key)
			require.Equal(t, mode != "disabled", ok)
			require.Equal(t, mode != "unlimited" && mode != "disabled", c.GetBool(BudgetLocalModelsOnly))
		}
	}
}

func TestDailyBudgetRoutes(t *testing.T) {
	if os.Getenv("YMS_TEST_PG") == "" {
		t.Skip("isolated PostgreSQL required")
	}
	db, e := sql.Open("postgres", os.Getenv("YMS_TEST_PG"))
	require.NoError(t, e)
	defer func() { require.NoError(t, db.Close()) }()
	db.SetMaxOpenConns(1)
	_, e = db.Exec("create temp table yms_budget_policy(uid bigint,mode text, disabled boolean,draining text);insert into yms_budget_policy values(5,'unlimited',false,null)")
	require.NoError(t, e)
	key := &service.APIKey{User: &service.User{Source: service.YunMoStarSource, SourceID: "5"}, Permissions: []string{"openai"}}
	for _, mode := range []string{"unlimited", "limited"} {
		_, e = db.Exec("update yms_budget_policy set mode=$1", mode)
		require.NoError(t, e)
		r := gin.New()
		r.POST("/v1/responses/*subpath", func(c *gin.Context) {
			fwd := service.IsForwardableOpenAIResponsesRequestPath(c)
			compact := service.IsOpenAIResponsesCompactPath(c)
			k, ok := attachBudget(c, &aibudget.Store{DB: db}, key)
			require.True(t, fwd)
			require.Equal(t, strings.Contains(c.Request.URL.Path, "compact"), compact)
			require.True(t, ok)
			require.NotNil(t, k.Budget)
			require.True(t, service.HasDailyBudget(c.Request.Context()))
		})
		for _, p := range []string{"/v1/responses/compact", "/v1/responses/compact/", "/v1/responses/", "/v1/responses/compact/%20", "/v1/responses/compact%20/"} {
			r.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("POST", p, nil))
		}
	}
}
