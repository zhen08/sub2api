package aibudget

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"time"
)

// RecoverExpired follows the settlement lock order. Never hold an entry lock
// while waiting for another user's advisory lock or for a live batch.
func (s *Store) RecoverExpired(ctx context.Context) error {
	rows, err := s.DB.QueryContext(ctx, `SELECT uid FROM (
 SELECT uid,lease FROM yms_budget_entries WHERE state='held' AND lease<=now()
 UNION ALL SELECT uid,lease FROM yms_budget_inflight WHERE lease<=now()
 ) due GROUP BY uid ORDER BY min(lease),uid LIMIT 100`)
	if err != nil {
		return err
	}
	defer closeRows(rows)
	var users []int64
	for rows.Next() {
		var uid int64
		if err = rows.Scan(&uid); err != nil {
			return err
		}
		users = append(users, uid)
	}
	if err = rows.Err(); err != nil {
		return err
	}
	var failures []error
	for _, uid := range users {
		if ctx.Err() != nil {
			return errors.Join(ctx.Err(), errors.Join(failures...))
		}
		err = s.expireUser(ctx, uid)
		var pg interface{ SQLState() string }
		if errors.As(err, &pg) && pg.SQLState() == "40P01" {
			err = s.expireUser(ctx, uid)
		}
		if err != nil {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}

func (s *Store) expireUser(ctx context.Context, uid int64) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer rollbackTx(tx)
	acquired, err := tryUserLock(ctx, tx, uid)
	if err != nil || !acquired {
		return err
	}
	res, err := tx.ExecContext(ctx, `WITH due AS (
 SELECT id FROM yms_budget_entries WHERE uid=$1 AND state='held' AND lease<=now()
 ORDER BY day,id LIMIT 100 FOR UPDATE SKIP LOCKED)
 UPDATE yms_budget_entries e SET state='unknown',lease_expired=true,reserved=0,lease=null,revision=revision+1,changed_at=now()
 FROM due WHERE e.id=due.id`, uid)
	if err != nil {
		return err
	}
	limited, _ := res.RowsAffected()
	// A missing command can mean a crash between dispatch and persistDaily.
	// Move the admission atomically. A late Settle can still use its original ID.
	res, err = tx.ExecContext(ctx, `WITH due AS (
 SELECT id FROM yms_budget_inflight WHERE uid=$1 AND lease<=now()
 ORDER BY day,id LIMIT 100 FOR UPDATE SKIP LOCKED),
 moved AS (DELETE FROM yms_budget_inflight f USING due WHERE f.id=due.id RETURNING f.*)
 INSERT INTO yms_budget_entries(id,uid,day,admitted,key_id,client,requested,model,state,fx_version,needs_review,lease_expired)
 SELECT id,uid,coalesce(day,$2::date),coalesce(admitted,lease),coalesce(key_id,0),coalesce(client,'unknown'),
 coalesce(requested,'unknown'),coalesce(requested,'unknown'),'unknown',fx_version,true,true FROM moved`, uid, Today())
	if err != nil {
		return err
	}
	unlimited, _ := res.RowsAffected()
	if err = tx.Commit(); err != nil {
		return err
	}
	if limited+unlimited > 0 {
		slog.Warn("unresolved daily reservations", "uid", uid, "limited", limited, "unlimited", unlimited)
	}
	return nil
}

// Both activation and background catch-up run under the same owner lock.
// NULL USD means a missing price. Attach FX for review but do not invent a cost.
func convertDay(ctx context.Context, tx *sql.Tx, uid int64, day string, version int64) error {
	_, err := tx.ExecContext(ctx, `WITH converted AS (
 UPDATE yms_budget_entries e SET fx_version=f.version,cny=e.usd*f.rate,
 state=CASE WHEN e.usd IS NULL THEN 'unpriced' ELSE 'settled' END,revision=e.revision+1,changed_at=now()
 FROM yms_budget_fx f WHERE f.version=$3 AND e.uid=$1 AND e.day=$2 AND e.state='unpriced' AND e.fx_version IS NULL
 RETURNING e.cny)
 INSERT INTO yms_budget_daily AS d(uid,day,spent)
 SELECT $1,$2,sum(cny) FROM converted HAVING sum(cny) IS NOT NULL
 ON CONFLICT(uid,day) DO UPDATE SET spent=d.spent+excluded.spent`, uid, day, version)
	return err
}

// Catch up even if the first publication was just before midnight. Only
// consider rates effective on the actual billing date.
func (s *Store) RecoverFX(ctx context.Context) error {
	rows, err := s.DB.QueryContext(ctx, `SELECT DISTINCT day,uid FROM yms_budget_entries
 WHERE state='unpriced' AND fx_version IS NULL AND day BETWEEN $1::date-89 AND $1::date
 AND day >= (SELECT min(effective) FROM yms_budget_fx)
 ORDER BY day,uid LIMIT 100`, Today())
	if err != nil {
		return err
	}
	defer closeRows(rows)
	type item struct {
		day time.Time
		uid int64
	}
	var due []item
	for rows.Next() {
		var d item
		if err = rows.Scan(&d.day, &d.uid); err != nil {
			return err
		}
		due = append(due, d)
	}
	if err = rows.Err(); err != nil {
		return err
	}
	var failures []error
	for _, d := range due {
		if ctx.Err() != nil {
			return errors.Join(ctx.Err(), errors.Join(failures...))
		}
		if err = s.convertMissing(ctx, d.uid, d.day.Format(time.DateOnly)); err != nil {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}

func (s *Store) convertMissing(ctx context.Context, uid int64, day string) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer rollbackTx(tx)
	acquired, err := tryUserLock(ctx, tx, uid)
	if err != nil || !acquired {
		return err
	}
	version, err := fx(ctx, tx, day)
	if err != nil || version == 0 {
		return err
	}
	if err = convertDay(ctx, tx, uid, day, version); err != nil {
		return err
	}
	if err = Notify(ctx, tx, uid, day); err != nil {
		return err
	}
	return tx.Commit()
}

func tryUserLock(ctx context.Context, tx *sql.Tx, uid int64) (bool, error) {
	var acquired bool
	err := tx.QueryRowContext(ctx, "SELECT pg_try_advisory_xact_lock(hashtextextended('ym-budget:'||$1::bigint::text,0))", uid).Scan(&acquired)
	return acquired, err
}
