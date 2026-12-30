//go:build unit

package handler

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/aibudget"
	"github.com/Wei-Shaw/sub2api/internal/assistantwire"
	"github.com/Wei-Shaw/sub2api/internal/config"
	mw "github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/Wei-Shaw/sub2api/internal/testutil"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	_ "github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

type assistantSlots struct {
	fakeConcurrencyCache
	full bool
}

func (s *assistantSlots) AcquireUserSlot(context.Context, int64, int, string) (bool, error) {
	return !s.full, nil
}
func (s *assistantSlots) IncrementWaitCount(context.Context, int64, int) (bool, error) {
	return !s.full, nil
}

type assistantKeys struct{ wsBudgetKeys }

func (*assistantKeys) UpdateLastUsed(context.Context, int64, time.Time) error { return nil }

// Run only in a dedicated Linux process with no external interfaces and a
// disposable PostgreSQL 16 cluster, after migrations 071, 073, 253, 254.
func TestAssistantPrivateGateway(t *testing.T) {
	if os.Getenv("YMS_ASSISTANT_ISOLATED_TEST") != "1" {
		t.Skip("isolated test process required")
	}
	interfaces, err := net.Interfaces()
	require.NoError(t, err)
	for _, i := range interfaces {
		require.True(t, i.Flags&net.FlagUp == 0 || i.Flags&net.FlagLoopback != 0)
	}
	db, err := sql.Open("postgres", "host=/work/g dbname=postgres user=lab sslmode=disable connect_timeout=3 statement_timeout=5000")
	require.NoError(t, err)
	defer db.Close()
	var isolated bool
	require.NoError(t, db.QueryRow("SELECT current_setting('listen_addresses')='' AND current_setting('data_directory')='/work/g/db' AND inet_server_addr() IS NULL").Scan(&isolated))
	require.True(t, isolated)
	_, err = db.Exec(`CREATE TABLE users(id bigint PRIMARY KEY,balance numeric(20,8),updated_at timestamptz,deleted_at timestamptz);
 CREATE TABLE api_keys(id bigint PRIMARY KEY,group_id bigint,deleted_at timestamptz);
 INSERT INTO yms_budget_fx(effective,rate) VALUES ('2000-01-01',1)`)
	require.NoError(t, err)
	gin.SetMode(gin.TestMode)
	for index, scenario := range []string{"ok", "deepseek", "qwen", "wrong_price", "other_free", "not_ready", "expired", "local429", "local503", "redirect", "unmetered", "upstream429", "unpriced", "reset"} {
		t.Run(scenario, func(t *testing.T) {
			uid := int64(70000 + index)
			model, platform := "kimi-k3.1-pro", service.PlatformKimi
			if scenario == "deepseek" {
				model, platform = "deepseek-flash", service.PlatformDeepseek
			}
			if scenario == "wrong_price" || scenario == "not_ready" || scenario == "expired" || scenario == "unpriced" || scenario == "qwen" {
				model, platform = "qwen4-35b-a3b-nvfp4", service.PlatformOpenAI
			}
			if scenario == "qwen" {
				_, err := db.Exec("INSERT INTO api_keys(id,group_id) VALUES($1,41011)", uid)
				require.NoError(t, err)
			}
			_, err := db.Exec("INSERT INTO users(id,balance) VALUES($1,100)", uid)
			require.NoError(t, err)
			_, err = db.Exec("INSERT INTO yms_budget_policy(uid,mode,cap) VALUES($1,'limited',100)", uid)
			require.NoError(t, err)
			var calls atomic.Int32
			provider := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.Header.Get("X-Assistant-Service") != "" || r.Header.Get("Authorization") != "Bearer kimi-key" || r.URL.Path != "/v1/chat/completions" {
					t.Error("unexpected provider headers or target")
				}
				switch scenario {
				case "redirect":
					http.Redirect(w, r, "/redirected", 307)
					return
				case "upstream429":
					w.WriteHeader(429)
					return
				case "unmetered":
					fmt.Fprint(w, "{}")
					return
				case "reset":
					panic(http.ErrAbortHandler)
				}
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprintf(w, `{"id":"fake","object":"chat.completion","model":"%s","choices":[{"index":0,"message":{"role":"assistant","content":"OK"},"finish_reason":"stop"}],"usage":{"prompt_tokens":11,"completion_tokens":7,"total_tokens":18}}`, model)
			}))
			defer provider.Close()
			cert := t.TempDir() + "/ca.pem"
			require.NoError(t, os.WriteFile(cert, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: provider.Certificate().Raw}), 0600))
			t.Setenv("SSL_CERT_FILE", cert)
			secret := "synthetic-token-01234567890123456789"
			t.Setenv("YMS_ASSISTANT_ENABLED", "true")
			t.Setenv("YMS_ASSISTANT_SERVICE_SHA256", fmt.Sprintf("%x", sha256.Sum256([]byte(secret))))
			t.Setenv("YMS_ASSISTANT_ROUTES", fmt.Sprintf(`{"%s":{"free":%t,"key_id":%d,"group_id":41011,"account_id":1,"platform":"%s","url":"%s/v1/chat/completions"}}`, model, platform == service.PlatformOpenAI, uid, platform, provider.URL))
			gate, err := assistantwire.Load()
			require.NoError(t, err)
			if platform == service.PlatformOpenAI {
				now := time.Now().UTC()
				if scenario == "expired" {
					now = now.Add(-2 * time.Minute)
				}
				file := t.TempDir() + "/ready.json"
				snapshot := fmt.Sprintf(`{"model":"%s","free":true,"key_id":%d,"group_id":41011,"account_id":1,"platform":"%s","url":"%s/v1/chat/completions","ready":true,"observed_at":"%s","expires_at":"%s"}`, model, uid, platform, provider.URL, now.Format(time.RFC3339Nano), now.Add(time.Minute).Format(time.RFC3339Nano))
				if scenario != "not_ready" {
					require.NoError(t, os.WriteFile(file, []byte(snapshot), 0600))
				}
				t.Setenv("YMS_ASSISTANT_QWEN_READY_FILE", file)
			}
			group := &service.Group{ID: 41011, IsExclusive: platform == service.PlatformOpenAI, Platform: platform, Status: service.StatusActive, Hydrated: true, RateMultiplier: 1}
			if scenario == "wrong_price" || scenario == "other_free" || scenario == "deepseek" || scenario == "qwen" || scenario == "not_ready" || scenario == "expired" {
				// A synthetic explicit group price, never a guessed family rate.
				price := 0.000001
				if platform == service.PlatformOpenAI && scenario != "wrong_price" || scenario == "other_free" {
					price = 0
				}
				group.ModelPricing = []service.ChannelModelPricing{{Platform: platform, Models: []string{model}, BillingMode: service.BillingModeToken, InputPrice: &price, OutputPrice: &price}}
			}
			key := &service.APIKey{ID: uid, Tags: []string{assistantwire.KeyTag}, UserID: uid, GroupID: &group.ID, Status: service.StatusActive, Group: group,
				User: &service.User{ID: uid, AllowedGroups: []int64{group.ID}, Source: service.YunMoStarSource, SourceID: fmt.Sprint(uid), Concurrency: 2, Balance: 100, Status: service.StatusActive}}
			cfg := &config.Config{RunMode: config.RunModeSimple}
			cfg.Default.RateMultiplier = 1
			api := service.NewAPIKeyService(&assistantKeys{wsBudgetKeys{k: key}}, nil, nil, nil, nil, nil, cfg)
			api.Budget = &aibudget.Store{DB: db}
			a := poolKimiAccount(1, group.ID, 0)
			a.Platform = platform
			a.Extra = map[string]any{"openai_responses_supported": false, service.AssistantOnlyExtraKey: platform == service.PlatformOpenAI}
			a.Credentials["base_url"] = provider.URL + "/v1"
			a.Credentials["model_mapping"] = map[string]any{model: model}
			accounts := []service.Account{*a}
			if scenario == "local503" {
				accounts = nil
			}
			repo := openAIImagesSizeRoutingAccountRepo{openAIImagesFailoverAccountRepo{accounts: accounts}}
			bills := testutil.NewUsageBillingRepository(db)
			pricing := service.NewBillingService(cfg, nil)
			gateway := service.NewOpenAIGatewayService(repo, &compositePoolUsageLogRepo{}, bills, nil, nil, nil, nil, cfg, nil, nil, pricing, nil, nil, nil, service.NewDeferredService(nil, nil, 0), nil, nil, service.NewModelPricingResolver(nil, pricing), nil, nil, service.NewSettingService(&userPolicyHandlerSettings{values: map[string]string{}}, cfg), nil)
			// Keep the billing, eligibility and auth paths in the same run mode.
			cache := service.NewBillingCacheService(nil, nil, nil, nil, nil, nil, cfg, nil)
			defer cache.Stop()
			h := NewOpenAIGatewayHandler(gateway, service.NewConcurrencyService(&assistantSlots{full: scenario == "local429"}), cache, api, nil, nil, nil, nil, cfg)
			router := gin.New()
			rg := router.Group(assistantwire.Prefix, AssistantAuth(gate), mw.ClientRequestID(), InboundEndpointMiddleware(), gin.HandlerFunc(mw.NewAPIKeyAuthMiddleware(api, nil, cfg)))
			run := h.AssistantRequest(db)
			rg.POST("/chat/completions", mw.GroupModelAllowlist(), mw.RejectConflictingRequestFields(), run)
			rg.GET("/sends/:sendID", run)
			rg.POST("/sends/:sendID/seal", run)
			router.POST("/v1/chat/completions", gin.HandlerFunc(mw.NewAPIKeyAuthMiddleware(api, nil, cfg)))
			payload := []byte(fmt.Sprintf(`{"model":"%s","messages":[{"role":"user","content":"Synthetic"}],"max_tokens":50,"stream":false}`, model))
			call := func(method, path, id string) *httptest.ResponseRecorder {
				req := httptest.NewRequest(method, "https://internal.invalid"+path, bytes.NewReader(payload))
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("Authorization", "Bearer synthetic-api-key")
				req.Header.Set("X-Assistant-Service", secret)
				req.Header.Set("X-Assistant-Model", model)
				req.Header.Set("X-Assistant-Send-ID", id)
				req.Header.Set("X-Assistant-Epoch", "epoch-01")
				req.Header.Set("X-Assistant-Request-Digest", fmt.Sprintf("%x", sha256.Sum256(payload)))
				req.Header.Set("X-Assistant-Deadline", time.Now().UTC().Add(time.Minute).Format(time.RFC3339Nano))
				rec := httptest.NewRecorder()
				router.ServeHTTP(rec, req)
				return rec
			}
			id := uuid.NewString()
			sealFirst := uuid.NewString()
			path := assistantwire.Prefix + "/sends/"
			require.Equal(t, 403, call("POST", "/v1/chat/completions", id).Code)
			require.Equal(t, 404, call("GET", path+id, id).Code)
			require.Equal(t, 200, call("POST", path+sealFirst+"/seal", sealFirst).Code)
			require.Equal(t, 409, call("POST", assistantwire.ChatPath, sealFirst).Code)
			results := make(chan *httptest.ResponseRecorder, 2)
			for range 2 {
				go func() { results <- call("POST", assistantwire.ChatPath, id) }()
			}
			first, second := <-results, <-results
			if first.Code == 409 {
				first, second = second, first
			}
			require.Equal(t, 409, second.Code, second.Body.String())
			r := call("GET", path+id, id)
			require.Equal(t, 200, r.Code, r.Body.String())
			var receipt assistantwire.Receipt
			require.NoError(t, json.Unmarshal(r.Body.Bytes(), &receipt))
			require.JSONEq(t, r.Body.String(), call("POST", path+id+"/seal", id).Body.String())
			t.Logf("status=%d calls=%d receipt=%s", first.Code, calls.Load(), r.Body.String())
			var billed int
			require.NoError(t, db.QueryRow("SELECT count(*) FROM usage_billing_dedup WHERE api_key_id=$1", uid).Scan(&billed))
			switch scenario {
			case "ok", "deepseek", "qwen":
				require.Equal(t, 200, first.Code, first.Body.String())
				require.Contains(t, first.Body.String(), "choices")
				require.Equal(t, "settled", receipt.Phase)
				require.Equal(t, 18, receipt.Total)
				require.Equal(t, 1, billed)
				var unchanged bool
				require.NoError(t, db.QueryRow("SELECT balance=100 FROM users WHERE id=$1", uid).Scan(&unchanged))
				require.True(t, unchanged, "simple mode must not debit wallets")
				if scenario == "qwen" {
					var free bool
					require.NoError(t, db.QueryRow(`SELECT u.balance=100 AND d.spent=0 AND e.usd=0 AND e.cny=0 AND e.uncached=11 AND e.output=7 AND e.state='settled'
  FROM users u JOIN yms_budget_entries e ON e.uid=u.id JOIN yms_budget_daily d USING(uid,day) WHERE u.id=$1`, uid).Scan(&free))
					require.True(t, free)
				}
			case "local429", "local503", "unpriced", "wrong_price", "other_free", "not_ready", "expired":
				require.Zero(t, calls.Load())
				require.Equal(t, "sealed_no_send", receipt.Phase)
				require.Equal(t, map[string]string{"local429": "local_capacity", "local503": "local_unavailable", "unpriced": "blocked", "wrong_price": "blocked", "other_free": "blocked", "not_ready": "blocked", "expired": "blocked"}[scenario], receipt.Reason)
				require.Zero(t, billed)
				return
			default:
				require.Equal(t, "unknown", receipt.Phase)
				require.NotEmpty(t, receipt.AttemptID)
				require.Zero(t, billed)
				_, err = db.Exec("DELETE FROM yms_budget_entries WHERE uid=$1", uid)
				require.Error(t, err, "armed ticket must be protected")
				require.NotEqual(t, 200, call("POST", assistantwire.ChatPath, uuid.NewString()).Code)
			}
			require.Equal(t, int32(1), calls.Load())
		})
	}
}
