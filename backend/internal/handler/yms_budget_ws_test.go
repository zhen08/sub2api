package handler

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/aibudget"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/Wei-Shaw/sub2api/internal/testutil"
	coderws "github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	_ "github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

type wsBudgetKeys struct {
	service.APIKeyRepository
	k *service.APIKey
}

func (s *wsBudgetKeys) GetByKeyForAuth(context.Context, string) (*service.APIKey, error) {
	k := *s.k
	return &k, nil
}

// Both endpoints may already be closed by a terminal frame or test cleanup.
func closeBudgetWS(c *coderws.Conn) { _ = c.CloseNow() }

type wsBudgetFixture struct {
	store          *aibudget.Store
	bills          service.UsageBillingRepository
	denySlot       atomic.Bool
	bridgeFailover bool
}

func newDailyBudgetStore(t *testing.T) (context.Context, *aibudget.Store) {
	t.Helper()
	dsn := os.Getenv("YMS_TEST_PG")
	if dsn == "" {
		t.Skip("isolated PostgreSQL required")
	}
	root, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, root.Close()) })
	schema := "ym_ws_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	_, err = root.Exec("CREATE SCHEMA " + schema)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := root.Exec("DROP SCHEMA " + schema + " CASCADE")
		require.NoError(t, err)
	})
	db, err := sql.Open("postgres", dsn+"&search_path="+schema)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	mig, err := os.ReadFile("../../migrations/253_yunmostar_budget.sql")
	require.NoError(t, err)
	_, err = db.Exec(string(mig) + `
 CREATE TABLE usage_billing_dedup(id bigserial primary key,request_id text,api_key_id bigint,request_fingerprint text,unique(request_id,api_key_id));
 CREATE TABLE usage_billing_dedup_archive(LIKE usage_billing_dedup INCLUDING ALL);`)
	require.NoError(t, err)
	store := &aibudget.Store{DB: db, Priced: func(string) bool { return true }}
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	t.Cleanup(cancel)
	_, err = store.Update(ctx, aibudget.Change{Actor: 1, Operation: "fx", Reason: "test", Rate: "7", From: aibudget.Today()})
	require.NoError(t, err)
	_, err = store.Update(ctx, aibudget.Change{Actor: 1, Operation: "limit", Reason: "test", UID: 5, Mode: "limited", Cap: "30"})
	require.NoError(t, err)
	return ctx, store
}
func TestDailyBudgetPassthroughWS(t *testing.T) {
	ctx, store := newDailyBudgetStore(t)
	db := store.DB
	var err error
	frames := make(chan int, 4)
	var attempts atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" {
			w.Header().Set("Content-Type", "application/json")
			n := attempts.Add(1)
			if n <= 3 {
				w.WriteHeader(400)
				fmt.Fprint(w, `{"error":{"message":"invalid input","type":"invalid_request_error"}}`)
				return
			}
			fmt.Fprintf(w, `{"id":"cmp_%d","object":"response.compaction","model":"gpt-5.1","output":[],"usage":{"input_tokens":1000,"output_tokens":20}}`, n)
			return
		}
		conn, e := coderws.Accept(w, r, &coderws.AcceptOptions{CompressionMode: coderws.CompressionContextTakeover})
		if e != nil {
			return
		}
		defer closeBudgetWS(conn)
		for n := 1; n < 4; n++ {
			if _, _, e = conn.Read(ctx); e != nil {
				return
			}
			frames <- n
			if e = conn.Write(ctx, coderws.MessageText, []byte(fmt.Sprintf(`{"type":"response.completed","response":{"id":"resp_budget_%d","model":"gpt-5.1","usage":{"input_tokens":20000,"output_tokens":20}}}`, n))); e != nil {
				return
			}
		}
	}))
	defer upstream.Close()
	h := newWSHarnessWithBudget(t, upstream.URL, &wsBudgetFixture{store: store, bills: testutil.NewUsageBillingRepository(db)})
	defer closeBudgetWS(h.clientConn)
	request := []byte(`{"type":"response.create","model":"gpt-5.1","prompt_cache_key":"budget-session","input":"test"}`)
	for n := 1; n <= 2; n++ {
		require.NoError(t, h.clientConn.Write(ctx, coderws.MessageText, request))
		_, _, err = h.clientConn.Read(ctx)
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			var count int
			return db.QueryRow("SELECT count(*) FROM yms_budget_entries WHERE state='settled' AND uid=5 AND reserved=0").Scan(&count) == nil && count == n
		}, 2*time.Second, 20*time.Millisecond)
	}
	_, err = store.Update(ctx, aibudget.Change{Actor: 1, Operation: "stop", Reason: "test", UID: 5, Mode: "paused", Version: 1})
	require.NoError(t, err)
	require.NoError(t, h.clientConn.Write(ctx, coderws.MessageText, request))
	_, _, err = h.clientConn.Read(ctx)
	require.Error(t, err)
	require.Equal(t, 2, len(frames))
	select {
	case <-h.handlerDone:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	// The same user's subsequent non-streaming and streaming requests share
	// the two WebSocket settlements, even on a different API key.
	var spent float64
	require.NoError(t, db.QueryRow("SELECT spent FROM yms_budget_daily WHERE uid=5").Scan(&spent))
	require.Greater(t, spent, 0.01)
	_, err = store.Update(ctx, aibudget.Change{Actor: 1, Operation: "cut", Reason: "test", UID: 5, Mode: "limited", Cap: "0.01", Version: 2})
	require.NoError(t, err)
	for _, stream := range []bool{false, true} {
		key := *h.apiKey
		key.ID++
		key.SourceID = "other"
		key.Ticket = nil
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "/v1/responses", strings.NewReader(fmt.Sprintf(`{"model":"gpt-5.1","stream":%v,"input":"test"}`, stream)))
		c.Request.Header.Set("Content-Type", "application/json")
		c.Set(string(middleware.ContextKeyAPIKey), &key)
		c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: key.UserID, Concurrency: 1})
		h.handler.Responses(c)
		require.Equal(t, 429, w.Code, w.Body.String())
		require.Contains(t, w.Body.String(), "user_daily_budget_exceeded")
		require.NotEmpty(t, w.Header().Get("Retry-After"))
		require.NotEmpty(t, w.Header().Get("X-Budget-Reset-At"))
	}

	for i := 0; i < 5; i++ {
		if i == 0 || i == 4 {
			mode, cap := "limited", "30"
			if i == 4 {
				mode, cap = "unlimited", ""
			}
			_, err = store.Update(ctx, aibudget.Change{Actor: 1, Operation: mode, Reason: "compact", UID: 5, Mode: mode, Cap: cap, Version: int64(3 + i/4)})
			require.NoError(t, err)
		}
		key := *h.apiKey
		key.Ticket = nil
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "/v1/responses/compact", strings.NewReader(`{"model":"gpt-5.1","input":[{"role":"user","content":"test"}]}`)).WithContext(service.WithDailyBudget(ctx))
		c.Request.Header.Set("Content-Type", "application/json")
		c.Set(string(middleware.ContextKeyAPIKey), &key)
		c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: key.UserID, Concurrency: 1})
		h.handler.Responses(c)
		want := 400
		if i >= 3 {
			want = 200
		}
		require.Equal(t, want, w.Code, w.Body.String())
		var count int
		require.NoError(t, db.QueryRow("SELECT count(*) FROM yms_budget_entries WHERE state<>'settled' OR reserved<>0").Scan(&count))
		require.Zero(t, count)
		require.NoError(t, db.QueryRow("SELECT count(*) FROM yms_budget_inflight").Scan(&count))
		require.Zero(t, count)
	}
	require.Equal(t, int32(5), attempts.Load())
	var count int
	require.NoError(t, db.QueryRow("SELECT count(*) FROM yms_budget_entries WHERE state='settled' AND cny>0 AND requested='gpt-5.1' AND model=requested").Scan(&count))
	require.Equal(t, 4, count)

	_, err = store.Update(ctx, aibudget.Change{Actor: 1, Operation: "restore", Reason: "slot test", UID: 5, Mode: "limited", Cap: "30", Version: 5})
	require.NoError(t, err)
	fixture := &wsBudgetFixture{store: store, bills: testutil.NewUsageBillingRepository(db)}
	other := newWSHarnessWithBudget(t, upstream.URL, fixture)
	require.NoError(t, other.clientConn.Write(ctx, coderws.MessageText, request))
	_, _, err = other.clientConn.Read(ctx)
	require.NoError(t, err)
	fixture.denySlot.Store(true)
	require.NoError(t, other.clientConn.Write(ctx, coderws.MessageText, request))
	_, _, err = other.clientConn.Read(ctx)
	require.Error(t, err)
	select {
	case <-other.handlerDone:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.Equal(t, 3, len(frames))
	require.NoError(t, db.QueryRow("SELECT count(*) FROM yms_budget_entries WHERE state='held'").Scan(&count))
	require.Zero(t, count)
}

func TestDailyBudgetFailedStream(t *testing.T) {
	ctx, store := newDailyBudgetStore(t)
	db := store.DB
	var calls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		usage := ""
		if n <= 8 {
			tokens := 0
			if n > 4 {
				tokens = 18000
			}
			usage = fmt.Sprintf(`,"usage":{"input_tokens":%d,"output_tokens":0,"total_tokens":%d}`, tokens, tokens)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(w, "event: response.failed\ndata: "+`{"type":"response.failed","response":{"id":"fail_%d","model":"gpt-5.1","status":"failed","error":{"code":"invalid_request_error","message":"bad input"}%s}}`+"\n\ndata: [DONE]\n\n", n, usage)
	}))
	defer upstream.Close()
	h := newWSHarnessWithBudget(t, upstream.URL, &wsBudgetFixture{store: store, bills: testutil.NewUsageBillingRepository(db)})
	defer closeBudgetWS(h.clientConn)
	for n := 1; n <= 9; n++ {
		key := *h.apiKey
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		reqCtx := context.WithValue(service.WithDailyBudget(ctx), ctxkey.ClientRequestID, fmt.Sprintf("stream-%d", n))
		c.Request = httptest.NewRequest("POST", "/v1/responses", strings.NewReader(`{"model":"gpt-5.1","input":"test","stream":true}`)).WithContext(reqCtx)
		c.Request.Header.Set("Content-Type", "application/json")
		c.Set(string(middleware.ContextKeyAPIKey), &key)
		c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: key.UserID, Concurrency: 1})
		h.handler.Responses(c)
		require.Equal(t, 200, w.Code, w.Body.String())
		require.Contains(t, w.Body.String(), "response.failed")
		var held, paid, pending int
		require.NoError(t, db.QueryRow(`SELECT count(*) filter(where state='held'),count(*) filter(where state='settled' AND uncached=18000 AND cny>0),(select count(*) from yms_budget_pending) FROM yms_budget_entries`).Scan(&held, &paid, &pending))
		require.Equal(t, max(0, n-8), held, "stream %d", n)
		require.Equal(t, min(4, max(0, n-4)), paid, "stream %d", n)
		require.Zero(t, pending)
	}
	require.Equal(t, int32(9), calls.Load())
}

func TestDailyBudgetWSTurnIdentity(t *testing.T) {
	for _, id := range []string{"", "reused"} {
		t.Run("response-id-"+id, func(t *testing.T) {
			ctx, store := newDailyBudgetStore(t)
			db := store.DB
			var calls atomic.Int32
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, err := coderws.Accept(w, r, &coderws.AcceptOptions{CompressionMode: coderws.CompressionContextTakeover})
				if err != nil {
					return
				}
				defer closeBudgetWS(conn)
				for {
					if _, _, err = conn.Read(ctx); err != nil {
						return
					}
					n := calls.Add(1)
					if err = conn.Write(ctx, coderws.MessageText, []byte(fmt.Sprintf(`{"type":"response.completed","response":{"id":%q,"model":"gpt-5.1","usage":{"input_tokens":%d,"output_tokens":20}}}`, id, 20000+n))); err != nil {
						return
					}
				}
			}))
			defer upstream.Close()
			h := newWSHarnessWithBudget(t, upstream.URL, &wsBudgetFixture{store: store, bills: testutil.NewUsageBillingRepository(db)})
			defer closeBudgetWS(h.clientConn)
			request := []byte(`{"type":"response.create","model":"gpt-5.1","input":"test"}`)
			turns := 1
			if id != "" {
				turns = 4
			}
			for range turns {
				require.NoError(t, h.clientConn.Write(ctx, coderws.MessageText, request))
				_, _, err := h.clientConn.Read(ctx)
				require.NoError(t, err)
			}
			if id != "" {
				_, err := store.Update(ctx, aibudget.Change{UID: 5, Actor: 1, Mode: "paused", Reason: "urgent", Operation: "stop", Version: 1})
				require.NoError(t, err)
			}
			require.NoError(t, h.clientConn.Write(ctx, coderws.MessageText, request))
			_, _, err := h.clientConn.Read(ctx)
			require.Error(t, err)
			select {
			case <-h.handlerDone:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			require.Equal(t, int32(turns), calls.Load())
			var paid, other, pending int
			require.NoError(t, db.QueryRow(`SELECT count(*) filter(where state='settled' and cny>0),count(*) filter(where state<>'settled'),(select count(*) from yms_budget_pending) FROM yms_budget_entries`).Scan(&paid, &other, &pending))
			require.Equal(t, turns, paid)
			require.Zero(t, other)
			require.Zero(t, pending)
		})
	}
}

func TestDailyBudgetRequestPriceAndRollup(t *testing.T) {
	ctx, store := newDailyBudgetStore(t)
	h := newWSHarnessWithBudget(t, "http://127.0.0.1:1", &wsBudgetFixture{store: store, bills: testutil.NewUsageBillingRepository(store.DB)})
	defer closeBudgetWS(h.clientConn)
	for _, upstream := range []string{"gpt-6-astra", "gpt-6.1-terra", "gpt-6-luna"} {
		k := *h.apiKey
		p := service.WithDailyBudget(ctx)
		done, err := k.ReserveDaily(p, "gpt-6-astra", nil)
		require.NoError(t, err)
		defer done()
		res := &service.OpenAIForwardResult{RequestID: upstream, Model: upstream, UpstreamModel: upstream, Usage: service.OpenAIUsage{InputTokens: 12000, OutputTokens: 800}}
		if upstream != "gpt-6-astra" {
			res.UserPolicyBillingModel = upstream
		}
		acct := &service.Account{ID: 999, Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey, Status: service.StatusActive}
		require.NoError(t, h.handler.gatewayService.RecordUsage(p, &service.OpenAIRecordUsageInput{APIKey: &k, User: k.User, Account: acct, Result: res}))
		var ok bool
		require.NoError(t, store.DB.QueryRow(`SELECT state='settled' AND model=requested AND requested='gpt-6-astra' AND upstream=$2 AND cny>0 FROM yms_budget_entries WHERE id=$1`, k.Ticket.ID, upstream).Scan(&ok))
		require.True(t, ok, upstream)
	}
	var ok bool
	require.NoError(t, store.DB.QueryRow(`SELECT calls=3 AND cost=3*(SELECT cny FROM yms_budget_entries WHERE upstream='gpt-6-astra') FROM yms_budget_rollup WHERE model='gpt-6-astra'`).Scan(&ok))
	require.True(t, ok)
}

func TestDailyBudgetFinalPricingMissing(t *testing.T) {
	ctx, store := newDailyBudgetStore(t)
	db := store.DB
	h := newWSHarnessWithBudget(t, "http://127.0.0.1:1", &wsBudgetFixture{store: store, bills: testutil.NewUsageBillingRepository(db)})
	defer closeBudgetWS(h.clientConn)
	k := *h.apiKey
	store.Priced = func(model string) bool { return model == "company-special-unpriced" }
	p := service.WithDailyBudget(ctx)
	done, e := k.ReserveDaily(p, "company-special-unpriced", nil)
	require.NoError(t, e)
	defer done()
	res := &service.OpenAIForwardResult{RequestID: "missing", Model: "company-special-unpriced", UpstreamModel: "gpt-6-luna", UserPolicyBillingModel: "gpt-6-luna", Usage: service.OpenAIUsage{InputTokens: 12000, OutputTokens: 800}}
	acct := &service.Account{ID: 999, Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey, Status: service.StatusActive}
	require.NoError(t, h.handler.gatewayService.RecordUsage(p, &service.OpenAIRecordUsageInput{APIKey: &k, User: k.User, Account: acct, Result: res}))
	var ok bool
	require.NoError(t, db.QueryRow(`SELECT state='unpriced' AND cny IS NULL AND usd IS NULL AND fx_version IS NOT NULL AND uncached+output=12800 AND reserved=0 FROM yms_budget_entries WHERE id=$1`, k.Ticket.ID).Scan(&ok))
	require.True(t, ok)
	_, e = k.ReserveDaily(p, "company-special-unpriced", nil)
	require.ErrorIs(t, e, aibudget.ErrBusy)
	policy, err := store.Read(ctx, "daily-budget", 5, "", "", "", 0)
	require.NoError(t, err)
	require.Contains(t, strings.ReplaceAll(string(policy), " ", ""), `"settlement_blocked":true`)
	for _, want := range []bool{true, false} {
		require.NoError(t, db.QueryRow("SELECT yms_budget_price_review($1,1,'verified price',4)", k.Ticket.ID).Scan(&ok))
		require.Equal(t, want, ok)
	}
	require.NoError(t, db.QueryRow("SELECT spent=28 AND alerts=3 AND (SELECT count(*)=1 FROM yms_budget_events) FROM yms_budget_daily WHERE uid=5").Scan(&ok))
	require.True(t, ok)
}

func TestDailyBudgetLocalCodexDiscovery(t *testing.T) {
	for _, path := range []string{"/models?format=codex", "/v1/models?client_version=1", "/backend-api/codex/models"} {
		h, upstream, groupID := newCodexModelsFailoverTestHandler(404)
		group := &service.Group{ID: groupID, Platform: service.PlatformOpenAI}
		group.CodexModelsManifestConfig.Enabled = true
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("GET", path, nil)
		c.Set(string(middleware.ContextKeyAPIKey), &service.APIKey{GroupID: &groupID, Group: group})
		c.Set(middleware.BudgetLocalModelsOnly, true)
		h.CodexModels(c)
		require.Empty(t, upstream.calls())
		require.Equal(t, 200, w.Code, w.Body.String())
		require.Contains(t, w.Body.String(), "models")
	}
}

func TestDailyBudgetWSTerminalOutcomes(t *testing.T) {
	ctx, store := newDailyBudgetStore(t)
	db := store.DB
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := coderws.Accept(w, r, &coderws.AcceptOptions{CompressionMode: coderws.CompressionContextTakeover})
		if err != nil {
			return
		}
		defer closeBudgetWS(conn)
		for i, usage := range []string{`,"usage":{"input_tokens":0,"output_tokens":0}`, "", `,"usage":{"input_tokens":300,"output_tokens":10}`} {
			if _, _, err = conn.Read(ctx); err != nil {
				return
			}
			code := "invalid_request_error"
			if i == 2 {
				code = "cyber_policy"
			}
			msg := fmt.Sprintf(`{"type":"response.failed","response":{"id":"failed_%d","model":"gpt-5.1","error":{"code":%q,"message":"rejected"}%s}}`, i, code, usage)
			if err = conn.Write(ctx, coderws.MessageText, []byte(msg)); err != nil {
				return
			}
		}
	}))
	defer upstream.Close()
	h := newWSHarnessWithBudget(t, upstream.URL, &wsBudgetFixture{store: store, bills: testutil.NewUsageBillingRepository(db)})
	defer closeBudgetWS(h.clientConn)
	for n := 1; n <= 3; n++ {
		require.NoError(t, h.clientConn.Write(ctx, coderws.MessageText, []byte(`{"type":"response.create","model":"gpt-5.1","input":"test"}`)))
		_, data, err := h.clientConn.Read(ctx)
		require.NoError(t, err)
		require.Contains(t, string(data), "response.failed")
		var held, paid, count int
		require.NoError(t, db.QueryRow(`SELECT count(*) filter(where state='held'),count(*) filter(where state='settled' and uncached=300 and output=10 and cny>0),count(*) FROM yms_budget_entries`).Scan(&held, &paid, &count))
		require.Equal(t, min(n-1, 1), held)
		require.Equal(t, max(0, n-2), paid)
		require.Equal(t, n-1, count)
	}
	closeBudgetWS(h.clientConn)
	select {
	case <-h.handlerDone:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestDailyBudgetWSBridgeFailoverAtEightyPercent(t *testing.T) {
	for _, failedTurn := range []int{1, 2} {
		t.Run(fmt.Sprintf("turn_%d", failedTurn), func(t *testing.T) {
			ctx, store := newDailyBudgetStore(t)
			_, err := store.DB.ExecContext(ctx, "INSERT INTO yms_budget_daily(uid,day,spent) VALUES(5,$1,24) ON CONFLICT(uid,day) DO UPDATE SET spent=24", aibudget.Today())
			require.NoError(t, err)
			var requests atomic.Int32
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := int(requests.Add(1))
				if n == failedTurn {
					w.Header().Set("Retry-After", "60")
					w.WriteHeader(http.StatusTooManyRequests)
					fmt.Fprint(w, `{"error":{"type":"usage_limit_reached","message":"The usage limit has been reached"}}`)
					return
				}
				w.Header().Set("Content-Type", "text/event-stream")
				fmt.Fprintf(w, "data: "+`{"type":"response.completed","response":{"id":"resp_%d","model":"gpt-5.1","output":[],"usage":{"input_tokens":1000,"output_tokens":20}}}`+"\n\n", n)
			}))
			defer upstream.Close()
			h := newWSHarnessWithBudget(t, upstream.URL, &wsBudgetFixture{store: store, bills: testutil.NewUsageBillingRepository(store.DB), bridgeFailover: true})
			defer closeBudgetWS(h.clientConn)
			for turn := 1; turn <= 3; turn++ {
				payload := fmt.Sprintf(`{"type":"response.create","model":"gpt-5.1","input":[{"role":"user","content":"question-%d"}]}`, turn)
				require.NoError(t, h.clientConn.Write(ctx, coderws.MessageText, []byte(payload)))
				_, data, err := h.clientConn.Read(ctx)
				require.NoError(t, err)
				require.Contains(t, string(data), "response.completed")
			}
			closeBudgetWS(h.clientConn)
			select {
			case <-h.handlerDone:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			require.Equal(t, int32(4), requests.Load())
			var count, settled int
			require.NoError(t, store.DB.QueryRow("SELECT count(*), count(*) FILTER (WHERE state='settled' AND cny>0) FROM yms_budget_entries").Scan(&count, &settled))
			require.Equal(t, 3, count)
			require.Equal(t, 3, settled)
		})
	}
}

// Simulate a proxy returning without AfterTurn. At 80% even one stale
// reservation would block the replacement before it can send a frame.
func TestDailyBudgetWSRetryWithoutAfterTurn(t *testing.T) {
	ctx, store := newDailyBudgetStore(t)
	ctx = service.WithDailyBudget(ctx)
	_, err := store.DB.ExecContext(ctx, "INSERT INTO yms_budget_daily(uid,day,spent) VALUES(5,$1,24) ON CONFLICT(uid,day) DO UPDATE SET spent=24", aibudget.Today())
	require.NoError(t, err)
	key := service.APIKey{ID: 123, Budget: store, User: &service.User{SourceID: "5"}}
	reserve := func() service.DailyTurn {
		stop, err := key.ReserveDaily(ctx, "gpt-5.1", nil)
		require.NoError(t, err)
		return service.DailyTurn{Ticket: key.Ticket, Stop: stop}
	}
	attempt := openAIWSBudgetAttempt{first: reserve()}
	defer attempt.stop()
	_, err = key.ReserveDaily(ctx, "gpt-5.1", nil)
	require.ErrorIs(t, err, aibudget.ErrBusy)
	attempt.stop()
	attempt.first = reserve()
	attempt.first.Stop() // normal first turn, followed by an unfinished later turn
	attempt.later.Store(2, reserve())
	attempt.stop()
	_, stale := attempt.later.Load(2)
	require.False(t, stale)
	attempt.first = reserve()
	attempt.first.Stop()
	unknown := reserve()
	unknown.Ticket.Dispatched.Store(1)
	attempt.later.Store(2, unknown)
	attempt.stop()
	attempt.stop()
	_, stale = attempt.later.Load(2)
	require.False(t, stale)
	var id string
	require.NoError(t, store.DB.QueryRow("SELECT id FROM yms_budget_entries WHERE state='held'").Scan(&id))
	require.Equal(t, unknown.Ticket.ID, id)
	_, err = key.ReserveDaily(ctx, "gpt-5.1", nil)
	require.ErrorIs(t, err, aibudget.ErrBusy, "ambiguous dispatch must remain protected")
}

func TestDailyBudgetMissingUsage(t *testing.T) {
	for _, stream := range []bool{true, false} {
		t.Run(fmt.Sprintf("stream=%t", stream), func(t *testing.T) {
			testMissingMeter(t, stream, "zero")
		})
	}
	t.Run("json_no_usage", func(t *testing.T) { testMissingMeter(t, false, "omitted") })
	t.Run("missing_output", func(t *testing.T) { testMissingMeter(t, false, "partial") })
}
func testMissingMeter(t *testing.T, stream bool, variant string) {
	omitted := variant == "omitted"
	ctx, s := newDailyBudgetStore(t)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !stream {
			w.Header().Set("Content-Type", "application/json")
			meter := `,"usage":{"input_tokens":0,"output_tokens":0}`
			if variant == "partial" {
				meter = `,"usage":{"input_tokens":100}`
			} else if omitted {
				meter = ""
			}
			fmt.Fprintf(w, `{"id":"resp_ok","model":"gpt-5.1","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"successful answer"}]}]%s}`, meter)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, `data: {"type":"response.output_text.delta","delta":"successful answer"}

data: {"type":"response.completed","response":{"id":"resp_ok","model":"gpt-5.1","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"successful answer"}]}]}}

data: [DONE]

`)
	}))
	defer upstream.Close()
	h := newWSHarnessWithBudget(t, upstream.URL, &wsBudgetFixture{store: s, bills: testutil.NewUsageBillingRepository(s.DB)})
	defer closeBudgetWS(h.clientConn)
	for n := 1; n <= 2; n++ {
		key := *h.apiKey
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		reqCtx := context.WithValue(service.WithDailyBudget(ctx), ctxkey.ClientRequestID, fmt.Sprintf("success-%d", n))
		c.Request = httptest.NewRequest("POST", "/v1/responses", strings.NewReader(fmt.Sprintf(`{"model":"gpt-5.1","input":"test","stream":%t}`, stream))).WithContext(reqCtx)
		c.Request.Header.Set("Content-Type", "application/json")
		c.Set(string(middleware.ContextKeyAPIKey), &key)
		c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: key.UserID, Concurrency: 1})
		h.handler.Responses(c)
		if omitted {
			require.Equal(t, 502, w.Code)
			var held int
			require.NoError(t, s.DB.QueryRow("SELECT count(*) FROM yms_budget_entries WHERE state='held' AND cny IS NULL").Scan(&held))
			require.Equal(t, 1, held)
			return
		}
		if n == 1 {
			require.Equal(t, 200, w.Code, w.Body.String())
			require.Contains(t, w.Body.String(), "successful answer")
		} else {
			require.Equal(t, 429, w.Code, w.Body.String())
		}
	}
	var unknown bool
	require.NoError(t, s.DB.QueryRow("select count(*)=1 and bool_and(state='unknown' and cny is null and usd is null and reserved=0) from yms_budget_entries").Scan(&unknown))
	require.True(t, unknown)
	policy, err := s.Read(ctx, "daily-budget", 5, "", "", "", 0)
	require.NoError(t, err)
	require.Contains(t, strings.ReplaceAll(string(policy), " ", ""), `"settlement_blocked":true`)
	var id string
	require.NoError(t, s.DB.QueryRow("SELECT id FROM yms_budget_entries WHERE meter_missing").Scan(&id))
	require.NoError(t, s.Release(ctx, &aibudget.Ticket{ID: id, UID: 5, Held: true}))
	tx, err := s.DB.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	require.NoError(t, aibudget.DiscardDuplicate(ctx, tx, &aibudget.Charge{Ticket: aibudget.Ticket{ID: id, UID: 5, Held: true}, MissingUsage: true}))
	require.NoError(t, tx.Commit())
	for _, want := range []bool{true, false} {
		var ok bool
		require.NoError(t, s.DB.QueryRow("SELECT yms_budget_meter_review($1,1,'provider invoice',4,100,2,3,10)", id).Scan(&ok))
		require.Equal(t, want, ok)
	}
	var correct bool
	require.NoError(t, s.DB.QueryRow(`SELECT spent=28 AND alerts=3 AND cost=28 AND calls=1 AND unresolved=0 AND uncached=100 AND cached=2 AND written=3 AND output=10
 AND (SELECT count(*) FROM yms_budget_events)=1 AND (SELECT count(*) FROM yms_budget_corrections WHERE action='meter')=1
 FROM yms_budget_daily JOIN yms_budget_rollup USING(uid,day)`).Scan(&correct))
	require.True(t, correct)
	_, err = s.Admit(ctx, 5, 7, "test", "gpt-5.1")
	require.NoError(t, err)
}

func TestDailyBudgetWSMissingUsage(t *testing.T) {
	for name, meter := range map[string]string{"missing": "", "zero": `,"usage":{"input_tokens":100,"output_tokens":0,"total_tokens":100}`, "contradiction": `,"usage":{"input_tokens":100,"output_tokens":1,"total_tokens":2100}`} {
		t.Run(name, func(t *testing.T) {
			ctx, s := newDailyBudgetStore(t)
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, err := coderws.Accept(w, r, &coderws.AcceptOptions{CompressionMode: coderws.CompressionContextTakeover})
				if err != nil {
					return
				}
				defer closeBudgetWS(conn)
				if _, _, err = conn.Read(ctx); err != nil {
					return
				}
				for _, msg := range []string{`{"type":"response.output_text.delta","delta":"answer"}`, `{"type":"response.completed","response":{"id":"resp_meter","model":"gpt-5.1","status":"completed"` + meter + `}}`} {
					if err = conn.Write(ctx, coderws.MessageText, []byte(msg)); err != nil {
						return
					}
				}
				_, _, _ = conn.Read(ctx)
			}))
			defer upstream.Close()
			h := newWSHarnessWithBudget(t, upstream.URL, &wsBudgetFixture{store: s, bills: testutil.NewUsageBillingRepository(s.DB)})
			defer closeBudgetWS(h.clientConn)
			require.NoError(t, h.clientConn.Write(ctx, coderws.MessageText, []byte(`{"type":"response.create","model":"gpt-5.1","input":"test"}`)))
			for _, event := range []string{"response.output_text.delta", "response.completed"} {
				_, data, err := h.clientConn.Read(ctx)
				require.NoError(t, err)
				require.Contains(t, string(data), event)
			}
			var count int
			require.NoError(t, s.DB.QueryRow("select count(*) from yms_budget_entries where state='unknown' and meter_missing and cny is null").Scan(&count))
			require.Equal(t, 1, count)
			_, err := s.Admit(ctx, 5, 7, "test", "gpt-5.1")
			require.ErrorIs(t, err, aibudget.ErrBusy)
		})
	}
}

func TestDailyBudgetDisableWhileDraining(t *testing.T) {
	ctx, s := newDailyBudgetStore(t)
	_, err := s.DB.Exec(`CREATE TABLE users(id bigint,email text,source text,source_id text,deleted_at timestamptz); INSERT INTO users VALUES (5,'u@example.test','yunmostar','5',null);
 CREATE TABLE api_keys(user_id bigint, status text,deleted_at timestamptz,updated_at timestamptz);
 INSERT INTO api_keys VALUES(5,'active',null,null);`)
	require.NoError(t, err)
	ticket, err := s.Admit(ctx, 5, 123, "codex", "gpt-5.1")
	require.NoError(t, err)
	tx, err := s.DB.Begin()
	require.NoError(t, err)
	ch := &aibudget.Charge{Ticket: *ticket, Model: "no-price", Unpriced: true, USD: "0"}
	require.NoError(t, aibudget.Prepare(ctx, tx, ch))
	require.NoError(t, aibudget.Settle(ctx, tx, ch))
	require.NoError(t, tx.Commit())
	_, err = s.Update(ctx, aibudget.Change{UID: 5, Operation: "edit", Actor: 1, Mode: "limited", Cap: "25", Version: 1, Reason: "test"})
	require.ErrorIs(t, err, aibudget.ErrBusy)
	yes := true
	_, err = s.Update(ctx, aibudget.Change{UID: 5, Operation: "disable", Actor: 1, Disabled: &yes, Version: 1, Reason: "disabled"})
	require.NoError(t, err)
	var ok bool
	require.NoError(t, s.DB.QueryRow("select mode='paused' and cap is null and disabled and draining is null and (select status='disabled' from api_keys) from yms_budget_policy where uid=5").Scan(&ok))
	require.True(t, ok)
	no := false
	_, err = s.Update(ctx, aibudget.Change{UID: 5, Operation: "enable", Actor: 1, Disabled: &no, Version: 2, Reason: "reinstated"})
	require.NoError(t, err)
	require.NoError(t, s.DB.QueryRow("select mode='paused' and not disabled and (select status='disabled' from api_keys) from yms_budget_policy where uid=5").Scan(&ok))
	require.True(t, ok)
}
func TestDailyBudgetExpiredBeforeRecovery(t *testing.T) {
	ctx, s := newDailyBudgetStore(t)
	for i := 0; i < 3; i++ {
		_, err := s.Admit(ctx, 5, 123, "codex", "gpt-5.1")
		require.NoError(t, err)
	}
	_, err := s.DB.Exec("update yms_budget_entries set lease=now()-interval '1 second'")
	require.NoError(t, err)
	for i := 0; i < 3; i++ {
		_, err = s.Admit(ctx, 5, 123, "codex", "gpt-5.1")
		require.ErrorIs(t, err, aibudget.ErrReview)
	}
	p, err := s.Read(ctx, "daily-budget", 5, "", "", "", 0)
	require.NoError(t, err)
	require.Contains(t, strings.ReplaceAll(string(p), " ", ""), `"settlement_blocked":true`)
}

func TestDailyBudgetMeterIntegrity(t *testing.T) {
	for _, variant := range []string{"jsonContradiction", "imageInput", "imageOutput", "imageValid", "sseProgress", "chatMissingOutput", "messagesMissingOutput", "chatZero", "messagesZero", "deltaZero", "chatReasoning", "correct"} {
		t.Run(variant, func(t *testing.T) {
			ctx, s := newDailyBudgetStore(t)
			_, err := s.DB.Exec("UPDATE yms_budget_policy SET cap=0.10 WHERE uid=5")
			require.NoError(t, err)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				meter := `"usage":{"input_tokens":100,"output_tokens":0,"total_tokens":2100}`
				switch variant {
				case "imageInput":
					meter = `"usage":{"input_tokens":100,"input_tokens_details":{"image_tokens":60},"total_tokens":2100}`
				case "imageOutput":
					meter = `"usage":{"input_tokens":100,"output_tokens_details":{"image_tokens":1},"total_tokens":2100}`
				case "imageValid":
					meter = `"usage":{"input_tokens":100,"output_tokens":2000,"input_tokens_details":{"image_tokens":60},"total_tokens":2100}`
				case "correct":
					meter = `"usage":{"input_tokens":100,"output_tokens":2000,"total_tokens":2100}`
				case "chatReasoning":
					meter = `"usage":{"input_tokens":100,"output_tokens":1900,"output_tokens_details":{"reasoning_tokens":100},"total_tokens":2100}`
				case "chatZero", "messagesZero", "deltaZero":
					meter = `"usage":{"input_tokens":100,"output_tokens":0,"total_tokens":100}`
				case "sseProgress":
					meter = ""
				case "chatMissingOutput", "messagesMissingOutput":
					meter = `"usage":{"input_tokens":100,"total_tokens":2100}`
				}
				resp := `{"id":"resp_1","object":"response","model":"gpt-5.1","status":"completed","output":[{"type":"message","id":"msg_a","role":"assistant","content":[{"type":"output_text","text":"` + strings.Repeat(" hello", 2000) + `"}]}]`
				if variant == "deltaZero" {
					resp = `{"id":"resp_1","object":"response","model":"gpt-5.1","status":"completed"`
				}
				if meter != "" {
					resp += "," + meter
				}
				resp += "}"
				if strings.HasPrefix(variant, "image") {
					resp = strings.Replace(resp, "resp_1", "resp_"+uuid.NewString(), 1)
				}
				if !strings.HasPrefix(variant, "image") && variant != "jsonContradiction" && variant != "correct" {
					w.Header().Set("Content-Type", "text/event-stream")
					if variant == "sseProgress" {
						fmt.Fprint(w, "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_1\",\"usage\":{\"input_tokens\":100,\"output_tokens\":0}}}\n\n")
					}
					fmt.Fprintf(w, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"%s\"}\n\ndata: {\"type\":\"response.completed\",\"response\":%s}\n\ndata: [DONE]\n\n", strings.Repeat(" hello", 2000), resp)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprint(w, resp)
			}))
			defer server.Close()
			h := newWSHarnessWithBudget(t, server.URL, &wsBudgetFixture{store: s, bills: testutil.NewUsageBillingRepository(s.DB)})
			defer closeBudgetWS(h.clientConn)
			for i := 0; i < 3; i++ {
				k := *h.apiKey
				w := httptest.NewRecorder()
				c, _ := gin.CreateTestContext(w)
				path := "/v1/responses"
				fn := h.handler.Responses
				body := fmt.Sprintf(`{"model":"gpt-5.1","input":"test","stream":%t}`, variant == "sseProgress" || variant == "deltaZero")
				if strings.HasPrefix(variant, "chat") || strings.HasPrefix(variant, "messages") {
					body = `{"model":"gpt-5.1","max_tokens":3000,"messages":[{"role":"user","content":"test"}],"stream":true}`
					fn = h.handler.ChatCompletions
					path = "/v1/chat/completions"
					if strings.HasPrefix(variant, "messages") {
						fn = h.handler.Messages
						path = "/v1/messages"
					}
				}
				c.Request = httptest.NewRequest("POST", path, strings.NewReader(body)).WithContext(context.WithValue(service.WithDailyBudget(ctx), ctxkey.ClientRequestID, fmt.Sprintf("trial-%d", i)))
				c.Request.Header.Set("Content-Type", "application/json")
				c.Set(string(middleware.ContextKeyAPIKey), &k)
				c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: k.UserID, Concurrency: 1})
				fn(c)
				if i == 0 {
					require.Equal(t, 200, w.Code)
					require.Contains(t, w.Body.String(), " hello")
				} else {
					require.Equal(t, 429, w.Code)
				}
			}
			var count, paid, review int
			require.NoError(t, s.DB.QueryRow(`select count(*),count(*) filter(where state='settled' and cny=0.21175),count(*) filter(where state='unknown' and meter_missing and cny is null) from yms_budget_entries`).Scan(&count, &paid, &review))
			require.Equal(t, 1, count)
			if variant == "imageValid" || variant == "correct" || variant == "chatReasoning" {
				require.Equal(t, 1, paid)
			} else {
				require.Equal(t, 1, review)
			}
		})
	}
}

func TestDailyBudgetEntryCursor(t *testing.T) {
	ctx, s := newDailyBudgetStore(t)
	day := aibudget.Today()
	_, e := s.DB.Exec(`insert into yms_budget_entries(id,uid,day,admitted,key_id,client,requested,model,state,usd,cny)
select gen_random_uuid(),5,$1,now()-i*interval '1 second',42,'codex','test','m'||i,'settled',1,7 from generate_series(1,101)i`, day)
	require.NoError(t, e)
	read := func(cursor string) []struct{ Model, Cursor string } {
		raw, e := s.Read(ctx, "usage-entries", 5, day, day, cursor, 0)
		require.NoError(t, e)
		var data []struct{ Model, Cursor string }
		require.NoError(t, json.Unmarshal(raw, &data))
		return data
	}
	p := read("")
	require.Len(t, p, 100)
	require.Equal(t, "m100", p[99].Model)
	require.NotEmpty(t, p[99].Cursor)
	ticket, err := s.Admit(ctx, 5, 42, "codex", "new-request")
	require.NoError(t, err)
	next := read(p[99].Cursor)
	require.Len(t, next, 1)
	require.Equal(t, "m101", next[0].Model)
	require.Empty(t, next[0].Cursor)
	p = read("")
	require.Equal(t, "m99", p[99].Model)
	require.NoError(t, s.Release(ctx, ticket))
	next = read(p[99].Cursor)
	require.Len(t, next, 2)
	require.Equal(t, "m100", next[0].Model)
	require.Equal(t, "m101", next[1].Model)
	_, err = s.Read(ctx, "usage-entries", 5, day, day, "invalid", 0)
	require.ErrorIs(t, err, aibudget.ErrInvalid)
	// Same microsecond across the entire page requires the UUID tie-breaker.
	_, err = s.DB.Exec("UPDATE yms_budget_entries SET admitted=now()")
	require.NoError(t, err)
	p = read("")
	next = read(p[99].Cursor)
	require.Len(t, next, 1)
	for _, entry := range p {
		require.NotEqual(t, next[0].Model, entry.Model)
	}
}
