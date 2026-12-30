package aibudget

import (
	"context"
	"database/sql"
	"errors"
	"github.com/google/uuid"
	_ "github.com/lib/pq"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

func closeTestDB(t *testing.T, db *sql.DB) {
	t.Helper()
	if err := db.Close(); err != nil {
		t.Errorf("close budget test database: %v", err)
	}
}

func dropTestSchema(t *testing.T, db *sql.DB, schema string) {
	t.Helper()
	if _, err := db.Exec("DROP SCHEMA " + schema + " CASCADE"); err != nil {
		t.Errorf("drop budget test schema %s: %v", schema, err)
	}
}

func rollbackTestTx(t *testing.T, tx *sql.Tx) {
	t.Helper()
	if err := tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
		t.Errorf("roll back budget test transaction: %v", err)
	}
}

func TestBudgetLedger(t *testing.T) {
	dsn := os.Getenv("YMS_TEST_PG")
	if dsn == "" {
		t.Skip("set YMS_TEST_PG to an isolated PostgreSQL instance")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestDB(t, db)
	ctx := context.Background()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	schema := "budget_test_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	_, err = db.Exec("CREATE SCHEMA " + schema)
	must(err)
	defer dropTestSchema(t, db, schema)
	testdb, err := sql.Open("postgres", dsn+"&search_path="+schema)
	must(err)
	defer closeTestDB(t, testdb)
	raw, err := os.ReadFile("../../migrations/253_yunmostar_budget.sql")
	must(err)
	_, err = testdb.Exec(string(raw))
	must(err)
	s := Store{testdb, func(model string) bool { return model == "known" }}
	change := Change{Actor: 1, Operation: "fx", Reason: "test", From: Today(), Rate: "7"}
	_, err = s.Update(ctx, change)
	must(err)
	change = Change{UID: 9, Actor: 1, Operation: "cap", Reason: "test", Mode: "limited", Cap: "70.00"}
	_, err = s.Update(ctx, change)
	must(err)
	_, err = s.Update(ctx, change)
	must(err)
	change.Operation = "stale"
	_, err = s.Update(ctx, change)
	if !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	if _, e := s.Admit(ctx, 9, 1, "codex", "unknown"); !errors.Is(e, ErrPrice) {
		t.Fatal(e)
	}
	var wg sync.WaitGroup
	tickets := make(chan *Ticket, 10)
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			v, e := s.Admit(ctx, 9, int64(i+1), "codex", "known")
			if e == nil {
				tickets <- v
			} else if !errors.Is(e, ErrBusy) {
				t.Error(e)
			}
		}()
	}
	wg.Wait()
	close(tickets)
	if len(tickets) != 3 {
		t.Fatalf("held %d", len(tickets))
	}
	settle := func(ticket *Ticket, x string) {
		tx, e := testdb.Begin()
		must(e)
		defer rollbackTestTx(t, tx)
		c := &Charge{Ticket: *ticket, USD: x, Model: "known"}
		must(Prepare(ctx, tx, c))
		must(Settle(ctx, tx, c))
		must(tx.Commit())
	}
	check := func(n int) {
		var a int
		must(testdb.QueryRow("SELECT count(*) FROM yms_budget_events").Scan(&a))
		if a != n {
			t.Fatalf("events %d want %d", a, n)
		}
	}
	first := <-tickets
	settle(first, "5")
	settle(first, "5")
	check(0)
	settle(<-tickets, "3")
	check(1)
	settle(<-tickets, "2")
	check(2)
	_, err = s.Admit(ctx, 9, 72, "codex", "known")
	if !errors.Is(err, ErrExceeded) {
		t.Fatal(err)
	}
	for _, k := range []string{"budget-fx", "daily-budgets", "budget-events", "usage-entries", "usage-rollups"} {
		r, e := s.Read(ctx, k, 9, Today(), Today(), "", 0)
		must(e)
		t.Log(k, string(r))
	}
}

// Opt-in live boundary test. Only runs in the final minutes of a Shanghai day.
func TestDailyBudgetLiveMidnight(t *testing.T) {
	if os.Getenv("YMS_TEST_MIDNIGHT") != "true" || ResetSeconds() > 300 {
		t.Skip("not in midnight window")
	}
	dsn := os.Getenv("YMS_TEST_PG")
	if dsn == "" {
		t.Skip("isolated PostgreSQL required")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestDB(t, db)
	schema := "ym_midnight_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	must := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	_, err = db.Exec("CREATE SCHEMA " + schema)
	must(err)
	defer dropTestSchema(t, db, schema)
	isolated, err := sql.Open("postgres", dsn+"&search_path="+schema)
	must(err)
	defer closeTestDB(t, isolated)
	mig, err := os.ReadFile("../../migrations/253_yunmostar_budget.sql")
	must(err)
	_, err = isolated.Exec(string(mig))
	must(err)
	s := Store{DB: isolated, Priced: func(string) bool { return true }}
	ctx := context.Background()
	day := Today()
	next := time.Now().In(Zone).AddDate(0, 0, 1).Format(time.DateOnly)
	_, err = s.Update(ctx, Change{Operation: "today", Actor: 1, Reason: "test", From: day, Rate: "7"})
	must(err)
	_, err = s.Update(ctx, Change{Operation: "tomorrow", Actor: 1, Reason: "test", From: next, Rate: "8", Version: 1})
	must(err)
	_, err = s.Update(ctx, Change{Operation: "cap", Actor: 1, Reason: "test", UID: 45, Mode: "limited", Cap: "30"})
	must(err)
	ticket, err := s.Admit(ctx, 45, 1, "codex", "test")
	must(err)
	stop := s.Renew(ticket)
	defer stop()
	t.Logf("before midnight %s rate #%d", ticket.At, ticket.FX)
	time.Sleep(time.Duration(ResetSeconds()+1) * time.Second)
	settle := func(ticket *Ticket) {
		tx, e := isolated.Begin()
		must(e)
		defer rollbackTestTx(t, tx)
		c := &Charge{Ticket: *ticket, USD: "1", Model: "test"}
		must(Prepare(ctx, tx, c))
		must(Settle(ctx, tx, c))
		must(tx.Commit())
	}
	settle(ticket)
	after, err := s.Admit(ctx, 45, 2, "codex", "test")
	must(err)
	settle(after)
	t.Logf("after midnight %s rate #%d", after.At, after.FX)
	var ok bool
	must(isolated.QueryRow("SELECT count(*)=2 AND bool_and((day=$1 AND spent=7) OR (day=$2 AND spent=8)) FROM yms_budget_daily", day, next).Scan(&ok))
	if !ok {
		t.Fatal("incorrect day/fx")
	}
}

func TestBudgetTransition(t *testing.T) {
	dsn := os.Getenv("YMS_TEST_PG")
	if dsn == "" {
		t.Skip("YMS_TEST_PG required")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestDB(t, db)
	schema := "transition_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	must := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	_, err = db.Exec("CREATE SCHEMA " + schema)
	must(err)
	defer dropTestSchema(t, db, schema)
	isolated, err := sql.Open("postgres", dsn+"&search_path="+schema)
	must(err)
	defer closeTestDB(t, isolated)
	mig, err := os.ReadFile("../../migrations/253_yunmostar_budget.sql")
	must(err)
	_, err = isolated.Exec(string(mig))
	must(err)
	s := Store{DB: isolated, Priced: func(string) bool { return true }}
	ctx := context.Background()
	_, err = s.Update(ctx, Change{Operation: "init", Actor: 1, Reason: "test", From: Today(), Rate: "7"})
	must(err)
	tk, err := s.Admit(ctx, 2, 1, "codex", "demo")
	must(err)
	policy := Change{Operation: "change", Actor: 1, Reason: "test", UID: 2, Mode: "limited", Cap: "30"}
	if _, err = s.Update(ctx, policy); !errors.Is(err, ErrBusy) {
		t.Fatalf("pending %v", err)
	}
	if _, err = s.Admit(ctx, 2, 99, "codex", "demo"); !errors.Is(err, ErrBusy) {
		t.Fatalf("did not drain: %v", err)
	}
	settle := func(ticket *Ticket, usd string) {
		tx, e := isolated.Begin()
		must(e)
		defer rollbackTestTx(t, tx)
		c := &Charge{Ticket: *ticket, USD: usd, Model: "demo"}
		must(Prepare(ctx, tx, c))
		must(Settle(ctx, tx, c))
		must(tx.Commit())
	}
	settle(tk, "0.1")
	must(s.ResumeDrains(ctx))
	if mode, e := s.Policy(ctx, 2); e != nil || mode != "limited" {
		t.Fatalf("resume: %s %v", mode, e)
	}
	for _, uid := range []int64{3, 4, 5} {
		tk, e := s.Admit(ctx, uid, 1, "codex", "demo")
		must(e)
		c := policy
		c.UID = uid
		c.Operation = uuid.NewString()
		if _, e = s.Update(ctx, c); !errors.Is(e, ErrBusy) {
			t.Fatal(e)
		}
		if uid == 3 {
			_, e = isolated.Exec("UPDATE yms_budget_policy SET drain_until=now()-interval '1 second' WHERE uid=3")
			must(e)
			must(s.ResumeDrains(ctx))
		} else {
			emergency := c
			emergency.Operation = uuid.NewString()
			emergency.Mode = "paused"
			emergency.Cap = ""
			if uid == 5 {
				emergency.Mode = "unlimited"
			}
			_, e = s.Update(ctx, emergency)
			must(e)
		}
		must(s.Release(ctx, tk))
		if _, e = s.Update(ctx, c); !errors.Is(e, ErrConflict) {
			t.Fatalf("stale drain %v", e)
		}
		if mode, e := s.Policy(ctx, uid); e != nil || uid != 5 && mode != "paused" || uid == 5 && mode != "unlimited" {
			t.Fatalf("override: %s %v", mode, e)
		}
	}
	for _, mode := range []string{"paused", "unlimited"} {
		c := policy
		c.UID = 6
		c.Operation = uuid.NewString()
		if mode == "unlimited" {
			c.Version = 2
		}
		_, err = s.Update(ctx, c)
		must(err)
		got, e := s.AdmitEstimated(ctx, 6, 1, "codex", "demo", func() (float64, bool) {
			c.Operation = uuid.NewString()
			c.Version++
			c.Mode = mode
			c.Cap = ""
			_, e := s.Update(ctx, c)
			must(e)
			return 1, true
		})
		if mode == "paused" && !errors.Is(e, ErrDisabled) {
			t.Fatalf("pause race %v", e)
		}
		if mode == "unlimited" {
			must(e)
			if got.Held {
				t.Fatal("wrong admission")
			}
			must(s.Release(ctx, got))
		}
	}
	_, err = s.Update(ctx, policy)
	must(err)
	tk, err = s.AdmitEstimated(ctx, 2, 99, "codex", "demo", func() (float64, bool) { return 0.2, true })
	must(err)
	var ok bool
	must(isolated.QueryRow("SELECT reserved=1.4 FROM yms_budget_entries WHERE id=$1", tk.ID).Scan(&ok))
	if !ok {
		t.Fatal("estimate ignored")
	}
	_, err = isolated.Exec("UPDATE yms_budget_entries SET state='unknown',reserved=0,lease=null WHERE id=$1", tk.ID)
	must(err)
	settle(tk, "2.9")
	settle(tk, "2.9")
	must(isolated.QueryRow("SELECT spent=21 AND alerts=1 FROM yms_budget_daily WHERE uid=2").Scan(&ok))
	if !ok {
		t.Fatal("late recovery duplicated")
	}
	policy.Operation = "lower"
	policy.Version = 1
	policy.Cap = "21"
	_, err = s.Update(ctx, policy)
	must(err)
	must(isolated.QueryRow("SELECT alerts=3 FROM yms_budget_daily WHERE uid=2").Scan(&ok))
	if !ok {
		t.Fatal("no alert on cap change")
	}
}

func TestBudgetTwoStores(t *testing.T) {
	dsn := os.Getenv("YMS_TEST_PG")
	if dsn == "" {
		t.Skip("YMS_TEST_PG required")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestDB(t, db)
	schema := "multi_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	must := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	_, err = db.Exec("CREATE SCHEMA " + schema)
	must(err)
	defer dropTestSchema(t, db, schema)
	var stores [2]Store
	for i := range stores {
		pool, e := sql.Open("postgres", dsn+"&search_path="+schema)
		must(e)
		defer closeTestDB(t, pool)
		pool.SetMaxOpenConns(25)
		pool.SetMaxIdleConns(25)
		stores[i] = Store{DB: pool, Priced: func(string) bool { return true }}
	}
	mig, err := os.ReadFile("../../migrations/253_yunmostar_budget.sql")
	must(err)
	_, err = stores[0].DB.Exec(string(mig))
	must(err)
	ctx := context.Background()
	_, err = stores[0].Update(ctx, Change{Operation: "init", Actor: 1, Reason: "test", From: Today(), Rate: "7"})
	must(err)
	_, err = stores[1].Update(ctx, Change{Operation: "limit", Actor: 1, Reason: "test", UID: 2, Mode: "limited", Cap: "30"})
	must(err)
	var wg sync.WaitGroup
	latencies := make([]time.Duration, 100)
	admitted := make(chan *Ticket, len(latencies))
	for i := range latencies {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			start := time.Now()
			ticket, e := stores[i%2].Admit(ctx, 2, int64(i+1), "codex", "demo")
			latencies[i] = time.Since(start)
			if e == nil {
				admitted <- ticket
			} else if !errors.Is(e, ErrBusy) {
				t.Error(e)
			}
		}(i)
	}
	wg.Wait()
	close(admitted)
	if len(admitted) != 3 {
		t.Fatalf("admitted %d", len(admitted))
	}
	slices.Sort(latencies)
	t.Logf("100 simultaneous requests, 2 pools x 25 connections, p50=%s p95=%s p99=%s waits=%d", latencies[49], latencies[94], latencies[98], stores[0].DB.Stats().WaitCount+stores[1].DB.Stats().WaitCount)
}

func TestBudgetInitialFXConvertsSameDayOnly(t *testing.T) {
	dsn := os.Getenv("YMS_TEST_PG")
	if dsn == "" {
		t.Skip("isolated PostgreSQL required")
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	db, err := sql.Open("postgres", dsn)
	must(err)
	defer closeTestDB(t, db)
	db.SetMaxOpenConns(1)
	schema := "ym_initial_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	_, err = db.Exec("CREATE SCHEMA " + schema + "; SET search_path TO " + schema)
	must(err)
	defer dropTestSchema(t, db, schema)
	mig, err := os.ReadFile("../../migrations/253_yunmostar_budget.sql")
	must(err)
	_, err = db.Exec(string(mig))
	must(err)
	s := &Store{DB: db, Priced: func(string) bool { return true }}
	ctx := context.Background()
	today := Today()
	tickets := make([]*Ticket, 3)
	for i := range tickets {
		tickets[i], err = s.Admit(ctx, 7, 42, "codex", "model")
		must(err)
	}
	tickets[0].Day = time.Now().In(Zone).AddDate(0, 0, -1).Format(time.DateOnly)
	post := func(ticket *Ticket) {
		tx, e := db.Begin()
		must(e)
		defer rollbackTestTx(t, tx)
		c := &Charge{Ticket: *ticket, Model: "model", USD: "4"}
		must(Prepare(ctx, tx, c))
		must(Settle(ctx, tx, c))
		must(tx.Commit())
	}
	post(tickets[0])
	post(tickets[1])
	_, err = s.Update(ctx, Change{From: today, Rate: "7", Actor: 1, Operation: "init", Reason: "test"})
	must(err)
	intent := Change{UID: 7, Mode: "limited", Cap: "30", Actor: 1, Operation: "switch", Reason: "test"}
	if _, err = s.Update(ctx, intent); !errors.Is(err, ErrBusy) {
		t.Fatal(err)
	}
	post(tickets[2])
	must(s.ResumeDrains(ctx))
	_, err = s.Update(ctx, intent)
	must(err)
	var ok bool
	must(db.QueryRow(`SELECT spent=56 AND alerts=3 AND (SELECT count(*)=1 FROM yms_budget_entries WHERE state='unpriced' AND day<$1 AND cny IS NULL)
 AND (SELECT count(*)=2 FROM yms_budget_entries WHERE state='settled' AND day=$1 AND cny=28)
 FROM yms_budget_daily WHERE uid=7 AND day=$1`, today).Scan(&ok))
	if !ok {
		t.Fatal("wrong conversion or duplicate charge")
	}
	if _, err = s.Admit(ctx, 7, 42, "codex", "model"); !errors.Is(err, ErrExceeded) {
		t.Fatal(err)
	}
}
