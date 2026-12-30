package routes

import (
	"context"
	"database/sql"
	"encoding/json"
	"github.com/Wei-Shaw/sub2api/internal/aibudget"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/handler"
	"github.com/Wei-Shaw/sub2api/internal/handler/admin"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	_ "github.com/lib/pq"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

func TestBudgetPlatformHTTP(t *testing.T) {
	dsn := os.Getenv("YMS_TEST_PG")
	if dsn == "" {
		t.Skip("YMS_TEST_PG required")
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	db, err := sql.Open("postgres", dsn)
	must(err)
	defer func() { must(db.Close()) }()
	schema := "ym_http_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	_, err = db.Exec("CREATE SCHEMA " + schema)
	must(err)
	defer func() {
		_, err := db.Exec("DROP SCHEMA " + schema + " CASCADE")
		must(err)
	}()
	isolated, err := sql.Open("postgres", dsn+"&search_path="+schema)
	must(err)
	defer func() { must(isolated.Close()) }()
	mig, err := os.ReadFile("../../../migrations/253_yunmostar_budget.sql")
	must(err)
	_, err = isolated.Exec(string(mig))
	must(err)
	store := &aibudget.Store{DB: isolated}
	svc := service.NewYunMoStarIntegrationService(nil, &service.APIKeyService{Budget: store}, &config.Config{})
	router := gin.New()
	registerYunMoStarIntegrationRoutes(router.Group("/api/v1/admin"), &handler.Handlers{Admin: &handler.AdminHandlers{YunMoStarIntegration: admin.NewYunMoStarIntegrationHandler(svc)}})
	ctx := context.Background()
	ticket, err := store.Admit(ctx, 1, 1, "codex", "private-model")
	must(err)
	tx, err := isolated.Begin()
	must(err)
	charge := &aibudget.Charge{Ticket: *ticket, Model: "private-model", USD: "0.1234567890", Input: 10}
	if os.Getenv("YMS_TEST_LOOPBACK") == "true" {
		// The platform publishes FX 7 and a CNY 30 cap. Conversion must
		// cross both thresholds and produce one acknowledged notification.
		charge.USD = "4"
	}
	must(aibudget.Prepare(ctx, tx, charge))
	must(aibudget.Settle(ctx, tx, charge))
	must(tx.Commit())
	req := func(method, path, body string) {
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequest(method, "/api/v1/admin/integrations/yunmostar"+path, strings.NewReader(body)))
		var result struct {
			Code int
			Data json.RawMessage
		}
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &result) != nil || result.Code != 0 || len(result.Data) == 0 {
			t.Fatalf("%s %d %s", path, w.Code, w.Body.String())
		}
	}
	rng := "?from=" + aibudget.Today() + "&to=" + aibudget.Today()
	for _, path := range []string{"/daily-budgets", "/users/1/daily-budget", "/users/1/usage-entries" + rng, "/usage-rollups" + rng, "/usage-changes" + rng, "/budget-fx", "/budget-events"} {
		req("GET", path, "")
	}
	req("POST", "/relay-bindings", `[{"uid":1,"external_id":"test","client":"codex"}]`)
	for _, tc := range []struct {
		body   string
		status int
	}{
		{`[{"uid":2,"external_id":"test","client":"gemini"},{"uid":2,"external_id":"b","client":"gemini"}]`, 409},
		{`[{"uid":2,"external_id":"c","client":"bogus"}]`, 400},
		{`[{"uid":1,"external_id":"a","client":"codex"},{"uid":2,"external_id":"a","client":"codex"}]`, 409},
		{`[{"uid":2,"external_id":"c","client":"codex"},{"uid":2,"external_id":"c","client":"codex"}]`, 200},
	} {
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequest("POST", "/api/v1/admin/integrations/yunmostar/relay-bindings", strings.NewReader(tc.body)))
		if w.Code != tc.status {
			t.Fatalf("bindings %s: %d", tc.body, w.Code)
		}
	}
	var keys string
	must(isolated.QueryRow("SELECT string_agg(external_id,',' ORDER BY external_id) FROM yms_budget_clients").Scan(&keys))
	if keys != "c,test" {
		t.Fatalf("partial write %s", keys)
	}
	if os.Getenv("YMS_TEST_LOOPBACK") == "true" {
		server := httptest.NewServer(router)
		defer server.Close()
		t.Log("loopback", server.URL)
		for i := 0; i < 60; i++ {
			var count int
			must(isolated.QueryRow("SELECT count(*) FROM yms_budget_events WHERE uid=1 AND levels=3 AND spent=28 AND attempts=1 AND acked_at IS NOT NULL").Scan(&count))
			if count == 1 {
				time.Sleep(3 * time.Second)
				return
			}
			time.Sleep(time.Second)
		}
		t.Fatal("no loopback client")
	}
	req("PUT", "/users/1/daily-budget", `{"mode":"paused","expected_version":0,"actor_id":1,"operation_id":"pause","reason":"test"}`)
	req("GET", "/budget-operations/pause", "")
	_, err = isolated.Exec("INSERT INTO yms_budget_events(uid,day,levels,spent,cap,reserved) VALUES(1,current_date,1,16,30,0),(2,current_date,1,16,30,0)")
	must(err)
	req("POST", "/budget-events/claim", "")
	var claim string
	must(isolated.QueryRow("SELECT claim_id::text FROM yms_budget_events WHERE id=2").Scan(&claim))
	release := `{"ids":[1],"unstarted":[2],"claim_id":"` + claim + `"}`
	req("POST", "/budget-events/ack", release)
	var ok bool
	must(isolated.QueryRow("SELECT count(*)=2 FROM yms_budget_events WHERE id=1 AND acked_at IS NOT NULL OR id=2 AND attempts=0 AND retry_after<=now() AND claim_id IS NULL").Scan(&ok))
	if !ok {
		t.Fatal("unstarted work consumed a retry")
	}
	req("POST", "/budget-events/claim", "")
	req("POST", "/budget-events/ack", release)
	must(isolated.QueryRow("SELECT claim_id::text<>$1 AND acked_at IS NULL AND attempts=1 FROM yms_budget_events WHERE id=2", claim).Scan(&ok))
	if !ok {
		t.Fatal("late release superseded new lease")
	}
}
