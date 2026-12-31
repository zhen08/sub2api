//go:build unit

package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/assistantwire"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/handler"
	"github.com/Wei-Shaw/sub2api/internal/repository"
	"github.com/google/uuid"
	_ "github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

// Run with scripts/test-assistant-isolated.sh. Use the generated injector,
// real auth cache, scheduler, ledger, usage writer and both HTTP handlers.
func TestAssistantWireTLS(t *testing.T) {
	if os.Getenv("YMS_ASSISTANT_ISOLATED_TEST") != "1" {
		t.Skip("isolated process required")
	}
	interfaces, err := net.Interfaces()
	require.NoError(t, err)
	for _, i := range interfaces {
		require.True(t, i.Flags&net.FlagUp == 0 || i.Flags&net.FlagLoopback != 0)
	}
	const addr = "127.0.0.1:18443"
	const secret = "synthetic-assistant-service-test-only"
	const kimi = "kimi-k3.1-pro"
	const deep = "deepseek-flash"
	const spark = assistantwire.SparkModel
	var calls atomic.Int32
	var missing atomic.Bool
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var body struct{ Model string }
		if r.URL.Path != "/v1/chat/completions" || r.Method != "POST" || json.NewDecoder(r.Body).Decode(&body) != nil ||
			r.Header.Get("X-Assistant-Service") != "" || r.Header.Get("Authorization") != "Bearer synthetic-"+body.Model {
			t.Error("wrong provider, credential or payload")
			w.WriteHeader(400)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if missing.Load() {
			fmt.Fprint(w, "{}")
			return
		}
		fmt.Fprintf(w, `{"id":"mock","object":"chat.completion","model":%q,"choices":[{"index":0,"message":{"role":"assistant","content":"OK"},"finish_reason":"stop"}],"usage":{"prompt_tokens":11,"completion_tokens":7,"total_tokens":18}}`, body.Model)
	}))
	defer upstream.Close()
	dir := t.TempDir()
	pair := upstream.TLS.Certificates[0]
	key, err := x509.MarshalPKCS8PrivateKey(pair.PrivateKey)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(dir+"/cert", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: pair.Certificate[0]}), 0600))
	require.NoError(t, os.WriteFile(dir+"/key", pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key}), 0600))
	for k, v := range map[string]string{
		"SSL_CERT_FILE": dir + "/cert", "RUN_MODE": "simple", "DATABASE_HOST": "/work/g", "DATABASE_USER": "lab", "DATABASE_DBNAME": "wiretest",
		"DATABASE_SSLMODE": "disable", "REDIS_HOST": "127.0.0.1", "REDIS_MIN_IDLE_CONNS": "1", "SERVER_MODE": "release",
		"YMS_AI_BUDGET_ENABLED": "true", "YMS_ASSISTANT_ENABLED": "true",
		"YMS_ASSISTANT_SERVICE_SHA256": fmt.Sprintf("%x", sha256.Sum256([]byte(secret))),
		"YMS_ASSISTANT_TLS_ADDR":       addr, "YMS_ASSISTANT_TLS_CERT": dir + "/cert", "YMS_ASSISTANT_TLS_KEY": dir + "/key",
		"YMS_ASSISTANT_QWEN_READY_FILE": dir + "/ready", "PRICING_REMOTE_URL": " ", "PRICING_HASH_URL": " ",
	} {
		t.Setenv(k, v)
	}
	cfg, err := config.LoadForBootstrap()
	require.NoError(t, err)
	require.True(t, cfg.UsesSharedSimpleModePool())
	require.Equal(t, "/work/g", cfg.Database.Host)
	require.Equal(t, "wiretest", cfg.Database.DBName)
	check, err := sql.Open("postgres", cfg.Database.DSN())
	require.NoError(t, err)
	defer check.Close()
	var isolated bool
	require.NoError(t, check.QueryRow("SELECT current_setting('listen_addresses')='' AND current_setting('data_directory')='/work/g/db' AND inet_server_addr() IS NULL").Scan(&isolated))
	require.True(t, isolated)

	// Seed before the first scheduler snapshot. Migrate via the same path as boot.
	client, db, err := repository.InitEnt(cfg)
	require.NoError(t, err)
	defer client.Close()
	exec := func(q string, args ...any) { t.Helper(); _, err := db.Exec(q, args...); require.NoError(t, err) }
	exec(`INSERT INTO users(id,email,password_hash,source,source_id,balance) VALUES(601,'mock@example.invalid','unused','yunmostar','701',100);
          INSERT INTO yms_budget_policy(uid,mode,cap) VALUES(701,'limited',100);
          INSERT INTO yms_budget_fx(effective,rate) VALUES('2000-01-01',7)`)
	routes := map[string]assistantwire.Route{}
	for i, model := range []string{kimi, deep, spark} {
		id := int64(1001 + i)
		p := []string{"kimi", "deepseek", "openai"}[i]
		routes[model] = assistantwire.Route{KeyID: id, GroupID: id, AccountID: id, Platform: p, URL: upstream.URL + "/v1/chat/completions", Free: model == spark}
		price := 0.000001
		if model == spark {
			price = 0
		}
		card := fmt.Sprintf(`[{"platform":%q,"models":[%q],"billing_mode":"token","input_price":%.6f,"output_price":%.6f}]`, p, model, price, price)
		exec("INSERT INTO groups(id,name,platform,is_exclusive,model_pricing,long_context_pricing_enabled) VALUES($1,$2,$3,true,$4,false)", id, model, p, card)
		exec("INSERT INTO user_allowed_groups(user_id,group_id) VALUES(601,$1)", id)
		cred := fmt.Sprintf(`{"base_url":%q,"api_protocol":"chat_completions","api_key":%q,"model_mapping":{%q:%q}}`, upstream.URL+"/v1", "synthetic-"+model, model, model)
		exec(`INSERT INTO accounts(id,name,platform,type,credentials,extra) VALUES($1,$2,$3,'apikey',$4,$5)`, id, model, p, cred, fmt.Sprintf(`{"openai_responses_supported":false,"yms_assistant_only":%t}`, model == spark))
		exec("INSERT INTO account_groups(account_id,group_id) VALUES($1,$1)", id)
		exec(`INSERT INTO api_keys(id,user_id,key,name,group_id,source,source_id,tags,permissions) VALUES($1,601,$2,$3,$1,'yunmostar',$3,'["purpose:hermes-assistant-v1"]','["openai"]')`, id, "private-"+model, model)
	}
	exec(`INSERT INTO api_keys(id,user_id,key,name,group_id) VALUES(2000,601,'ordinary','existing',1001)`)
	employee := os.Getenv("TEST_EMPLOYEE_ROUTE") == "1"
	issuer, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	scope := strings.Repeat("d", 64)
	if employee {
		der, e := x509.MarshalPKIXPublicKey(&issuer.PublicKey)
		require.NoError(t, e)
		t.Setenv("YMS_ASSISTANT_ISSUER_SPKI", base64.StdEncoding.EncodeToString(der))
		t.Setenv("YMS_ASSISTANT_ROUTE_SHA256", scope)
		for m, v := range routes {
			v.KeyID = 0
			routes[m] = v
		}
		exec(`UPDATE api_keys SET source='ymp-assistant' WHERE user_id=601 AND id<>2000;
   INSERT INTO users(id,email,password_hash,source,source_id,balance) VALUES(602,'second@example.invalid','unused','yunmostar','702',0);
   INSERT INTO user_allowed_groups(user_id,group_id) VALUES(602,1001),(602,1002);
   INSERT INTO api_keys(user_id,key,name,group_id,source,source_id,tags,permissions)
   SELECT 602,'second-'||key,name,group_id,source,'second-'||source_id,tags,permissions FROM api_keys WHERE user_id=601 AND source='ymp-assistant'`)
	}
	raw, err := json.Marshal(routes)
	require.NoError(t, err)
	t.Setenv("YMS_ASSISTANT_ROUTES", string(raw))
	app, err := initializeApplication(handler.BuildInfo{Version: "test"})
	require.NoError(t, err)
	defer app.Cleanup()
	require.NotNil(t, app.Assistant)
	// A misconfigured private port must leave the main listener operational.
	collision := &Application{Assistant: app.Assistant, Server: &http.Server{Addr: addr, Handler: app.Server.Handler}}
	serve, stop, err := collision.startGateways(nil)
	require.NoError(t, err)
	probe, err := http.Get("http://" + addr + "/health")
	require.NoError(t, err)
	require.NoError(t, probe.Body.Close())
	require.Equal(t, 200, probe.StatusCode)
	stop()
	require.NoError(t, collision.Server.Close())
	require.NoError(t, <-serve)

	app.Server.Addr = "127.0.0.1:18444"
	serve, closeTLS, err := app.startGateways(nil)
	require.NoError(t, err)
	defer closeTLS()
	defer func() { require.NoError(t, app.Server.Close()); require.NoError(t, <-serve) }()
	public := "http://" + app.Server.Addr
	httpClient := upstream.Client()
	httpClient.Timeout = 10 * time.Second
	const private = "https://" + addr
	call := func(base, method, path, model, token, id string) (int, string) {
		t.Helper()
		body := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"mock"}],"max_tokens":50,"stream":false}`, model)
		req, err := http.NewRequest(method, base+path, strings.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+token)
		if base == private {
			req.Header.Set("X-Forwarded-For", "192.0.2.10")
			req.Header.Set("X-Assistant-Service", secret)
			req.Header.Set("X-Assistant-Model", model)
			req.Header.Set("X-Assistant-Send-ID", id)
			req.Header.Set("X-Assistant-Epoch", "test")
			req.Header.Set("X-Assistant-Request-Digest", fmt.Sprintf("%x", sha256.Sum256([]byte(body))))
			req.Header.Set("X-Assistant-Deadline", time.Now().UTC().Add(time.Minute).Format(time.RFC3339Nano))
		}
		if employee && base == private && (token == "private-"+model || token == "second" || token == "missing" || token == "tamper") {
			uid := "701"
			if token == "second" {
				uid = "702"
			}
			if token == "missing" {
				uid = "703"
			}
			hash := sha256.Sum256([]byte(strings.Join([]string{"yunmostar/assistant/send/v1", uid, scope, id, "test", model, req.Header.Get("X-Assistant-Request-Digest"), req.Header.Get("X-Assistant-Deadline")}, "\n")))
			sig, e := ecdsa.SignASN1(rand.Reader, issuer, hash[:])
			require.NoError(t, e)
			if token == "tamper" {
				uid = "702"
			}
			req.Header.Set("Authorization", "Bearer "+uid+"."+base64.RawURLEncoding.EncodeToString(sig))
		}
		resp, err := httpClient.Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		data, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		return resp.StatusCode, string(data)
	}
	const chat = assistantwire.ChatPath
	const lookup = assistantwire.Prefix + "/sends/"
	const ordinary = "/v1/chat/completions"
	id := uuid.NewString()
	for _, tc := range []struct {
		base, path, key string
		status          int
	}{
		{public, chat, "ordinary", 404}, {private, ordinary, "ordinary", 404}, {private, chat, "ordinary", 403},
		{private, chat, "private-" + deep, 403}, {public, ordinary, "private-" + kimi, 403},
	} {
		code, _ := call(tc.base, "POST", tc.path, kimi, tc.key, id)
		require.Equal(t, tc.status, code, tc.path)
	}
	require.Zero(t, calls.Load())
	code, body := call(public, "POST", ordinary, kimi, "ordinary", id)
	require.Equal(t, 200, code, body)
	require.Contains(t, body, "choices")
	require.Equal(t, int32(1), calls.Load())
	if employee {
		for _, token := range []string{"missing", "tamper"} {
			code, _ = call(private, "POST", chat, deep, token, uuid.NewString())
			require.Equal(t, 403, code)
		}
		exec("UPDATE yms_budget_policy SET disabled=true WHERE uid=701")
	} else {
		exec("UPDATE yms_budget_policy SET mode='unlimited',cap=NULL WHERE uid=701")
	}
	code, _ = call(private, "POST", chat, deep, "private-"+deep, uuid.NewString())
	require.Equal(t, 403, code)
	exec("UPDATE yms_budget_policy SET mode='limited',cap=100,disabled=false WHERE uid=701")
	code, _ = call(private, "POST", chat, spark, "private-"+spark, id)
	require.Equal(t, 503, code)
	require.Equal(t, int32(1), calls.Load())
	now := time.Now().UTC()
	ready, err := json.Marshal(struct {
		assistantwire.Route
		Model    string    `json:"model"`
		Ready    bool      `json:"ready"`
		Observed time.Time `json:"observed_at"`
		Expires  time.Time `json:"expires_at"`
	}{routes[spark], spark, true, now, now.Add(time.Minute)})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(dir+"/ready", ready, 0600))
	// The zero price belongs to the entire group. An extra binding makes
	// that group unsuitable even if the configured key itself is valid.
	exec("INSERT INTO api_keys(id,user_id,key,name,group_id) VALUES(2001,601,'extra','extra',1003)")
	code, _ = call(private, "POST", chat, spark, "private-"+spark, uuid.NewString())
	require.NotEqual(t, 200, code)
	require.Equal(t, int32(1), calls.Load())
	exec("UPDATE api_keys SET deleted_at=now() WHERE id=2001")
	for _, model := range []string{deep, kimi, spark} {
		id = uuid.NewString()
		token := "private-" + model
		before := calls.Load()
		code, body = call(private, "POST", chat, model, token, id)
		require.Equal(t, 200, code, model+" "+body)
		require.Contains(t, body, "choices")
		code, _ = call(private, "POST", chat, model, token, id)
		require.Equal(t, 409, code)
		code, body = call(private, "GET", lookup+id, model, token, id)
		require.Equal(t, 200, code)
		var receipt assistantwire.Receipt
		require.NoError(t, json.Unmarshal([]byte(body), &receipt))
		require.Equal(t, "settled", receipt.Phase)
		require.Equal(t, 18, receipt.Total)
		code, sealed := call(private, "POST", lookup+id+"/seal", model, token, id)
		require.Equal(t, 200, code)
		require.JSONEq(t, body, sealed)
		require.Equal(t, before+1, calls.Load())
		var matched bool
		require.NoError(t, db.QueryRow(`SELECT count(*)=1 FROM yms_assistant_sends s
            JOIN yms_budget_entries e ON e.id=s.ticket AND e.uid=s.uid AND e.key_id=s.key_id
            JOIN usage_billing_dedup b ON b.api_key_id=s.key_id AND b.request_id='client:'||s.gateway_id::text
            WHERE s.send_id=$1 AND s.model=$2 AND e.state='settled' AND e.model=s.model
            AND e.uncached=11 AND e.output=7 AND e.usd=$3 AND e.cny=7*e.usd`, id, model, map[bool]string{true: "0", false: "0.000018"}[model == spark]).Scan(&matched))
		require.True(t, matched, model)
		t.Logf("%s: one dispatch, one daily settlement, one dedup record, 18 tokens", model)
	}
	// A response without a meter blocks all models for the same owner.
	missing.Store(true)
	code, _ = call(private, "POST", chat, kimi, "private-"+kimi, uuid.NewString())
	require.Equal(t, 502, code)
	missing.Store(false)
	code, _ = call(private, "POST", chat, deep, "private-"+deep, uuid.NewString())
	require.NotEqual(t, 200, code)
	require.Equal(t, int32(5), calls.Load())
	require.Eventually(t, func() bool {
		var ok bool
		err := db.QueryRow(`SELECT (SELECT balance=100 FROM users WHERE id=601)
        AND (SELECT spent=3*7*0.000018 FROM yms_budget_daily WHERE uid=701)
        AND (SELECT count(*)=4 FROM usage_logs WHERE user_id=601 AND input_tokens=11 AND output_tokens=7)
        AND (SELECT count(*)=3 FROM usage_logs l JOIN yms_assistant_sends s ON s.key_id=l.api_key_id AND l.request_id='client:'||s.gateway_id::text
            JOIN yms_budget_entries e ON e.id=s.ticket AND e.usd=l.actual_cost WHERE s.phase='settled' AND l.ip_address='127.0.0.1')
        AND (SELECT count(*)=1 FROM yms_assistant_sends WHERE phase='unknown')`).Scan(&ok)
		return err == nil && ok
	}, 5*time.Second, 100*time.Millisecond)

	if employee {
		// An unknown send for 701 cannot consume 702's budget or block 702.
		code, _ = call(private, "GET", lookup+id, spark, "second", id)
		require.Equal(t, 409, code)
		for _, m := range []string{deep, kimi, spark} {
			code, body = call(private, "POST", chat, m, "second", uuid.NewString())
			require.Equal(t, 200, code, body)
		}
		var matched bool
		require.NoError(t, db.QueryRow(`SELECT count(*)=3 AND sum(e.cny)=2*7*0.000018 FROM yms_assistant_sends s JOIN yms_budget_entries e ON e.id=s.ticket JOIN api_keys k ON k.id=s.key_id WHERE e.uid=s.uid AND s.uid=702 AND k.user_id=602 AND e.client='project_assistant' AND s.phase='settled'`).Scan(&matched))
		require.True(t, matched)
		exec("INSERT INTO yms_budget_policy(uid,mode,cap) VALUES(702,'limited',0.01);UPDATE yms_budget_daily SET spent=1 WHERE uid=702")
		code, _ = call(private, "POST", chat, kimi, "second", uuid.NewString())
		require.Equal(t, 429, code)
		exec("UPDATE yms_budget_policy SET mode='paused',cap=NULL WHERE uid=702")
		code, _ = call(private, "POST", chat, spark, "second", uuid.NewString())
		require.Equal(t, 403, code)
		exec("UPDATE yms_budget_policy SET mode='unlimited' WHERE uid=702")
		code, body = call(private, "POST", chat, deep, "second", uuid.NewString())
		require.Equal(t, 200, code, body)
		exec("UPDATE users SET status='disabled' WHERE id=602")
		code, _ = call(private, "POST", chat, deep, "second", uuid.NewString())
		require.Equal(t, 403, code)
		require.Equal(t, int32(9), calls.Load())
	}
	// A supervised replacement inherits only the public listener. The old
	// worker still owns the private port until the new worker reports READY.
	inherited, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	next := &Application{Assistant: app.Assistant, Server: &http.Server{Handler: app.Server.Handler}}
	nextServe, stopNext, err := next.startGateways(inherited)
	require.NoError(t, err)
	defer stopNext()
	defer func() { require.NoError(t, next.Server.Close()); require.NoError(t, <-nextServe) }()
	closeTLS()
	httpClient.CloseIdleConnections()
	require.Eventually(t, func() bool {
		resp, err := httpClient.Get(private + lookup + id)
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusForbidden
	}, 3*time.Second, 50*time.Millisecond, "replacement must acquire private TLS after the previous worker drains")
	code, body = call(private, "GET", lookup+id, spark, "private-"+spark, id)
	require.Equal(t, 200, code)
	require.Contains(t, body, `"phase":"settled"`)
	if employee {
		require.Equal(t, int32(9), calls.Load())
	} else {
		require.Equal(t, int32(5), calls.Load())
	}
}
