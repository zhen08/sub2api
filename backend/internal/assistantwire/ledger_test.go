package assistantwire

import (
	"context"
	"database/sql"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/aibudget"
	"github.com/google/uuid"
	_ "github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

// Like the handler test, run in a disposable PG16 process with no external
// interfaces. A second DB pool simulates another worker contending for the row.
func TestAssistantSealAndArm(t *testing.T) {
	if os.Getenv("YMS_ASSISTANT_ISOLATED_TEST") != "1" {
		t.Skip("isolated test process required")
	}
	interfaces, err := net.Interfaces()
	require.NoError(t, err)
	for _, i := range interfaces {
		require.True(t, i.Flags&net.FlagUp == 0 || i.Flags&net.FlagLoopback != 0)
	}
	open := func() *sql.DB {
		db, err := sql.Open("postgres", "host=/work/g dbname=postgres user=lab sslmode=disable connect_timeout=3 statement_timeout=5000")
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		var isolated bool
		require.NoError(t, db.QueryRow("SELECT current_setting('listen_addresses')='' AND current_setting('data_directory')='/work/g/db' AND inet_server_addr() IS NULL").Scan(&isolated))
		require.True(t, isolated)
		return db
	}
	a, b := open(), open()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	_, err = a.ExecContext(ctx, "INSERT INTO yms_budget_fx(effective,rate) VALUES('1999-01-01',1)")
	require.NoError(t, err)
	store := aibudget.Store{DB: a, Priced: func(string) bool { return true }}
	for n := range 32 {
		uid := int64(930000 + n)
		_, err = a.ExecContext(ctx, "INSERT INTO yms_budget_policy(uid,mode,cap) VALUES ($1,'limited',100)", uid)
		require.NoError(t, err)
		c := Call{DB: a, UID: uid, Deadline: time.Now().Add(time.Minute), Route: Route{KeyID: 3, AccountID: 2, GroupID: 1, Platform: "kimi"},
			Receipt: Receipt{SendID: uuid.NewString(), Model: "kimi-k3.1-pro", Digest: strings.Repeat("a", 64), Epoch: "epoch"}}
		require.NoError(t, c.Begin(ctx, uuid.NewString()))
		ticket, err := store.Admit(ctx, uid, 3, "unknown", c.Model)
		require.NoError(t, err)
		ticket.Dispatched = new(atomic.Int32)
		c.Ticket = ticket
		control := c
		control.control = true
		control.DB = b
		mismatch := control
		mismatch.Epoch = "different"
		require.NoError(t, mismatch.Seal(ctx, 0))
		_, err = mismatch.Read(ctx)
		require.ErrorIs(t, err, ErrConflict)
		require.ErrorIs(t, c.Begin(ctx, uuid.NewString()), ErrConflict)
		// Exercise both deterministic orders and actual contention.
		var armErr error
		switch n {
		case 0:
			require.NoError(t, control.Seal(ctx, 0))
			armErr = c.arm(ctx)
			require.Error(t, armErr)
		case 1:
			armErr = c.arm(ctx)
			require.NoError(t, armErr)
			require.NoError(t, control.Seal(ctx, 0))
		default:
			seal := make(chan error, 1)
			go func() { seal <- control.Seal(ctx, 0) }()
			armErr = c.arm(ctx)
			require.NoError(t, <-seal)
		}
		r, err := control.Read(ctx)
		require.NoError(t, err)
		if armErr == nil {
			require.Equal(t, "armed", r.Phase)
			require.Equal(t, c.AttemptID, r.AttemptID)
			require.Equal(t, int32(1), ticket.Dispatched.Load())
			require.NoError(t, c.Finish(ctx, 502))
			require.NoError(t, control.Seal(ctx, 0))
			r, err = control.Read(ctx)
			require.NoError(t, err)
			require.Equal(t, "unknown", r.Phase)
		} else {
			require.ErrorIs(t, armErr, sql.ErrNoRows)
			require.Equal(t, "sealed_no_send", r.Phase)
			require.Empty(t, r.AttemptID)
			require.Zero(t, ticket.Dispatched.Load())
		}
		require.Error(t, c.arm(ctx))
		require.NoError(t, store.Release(ctx, ticket))
	}
}
