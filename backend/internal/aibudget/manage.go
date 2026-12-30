package aibudget

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"github.com/google/uuid"
	"regexp"
	"strconv"
	"strings"
	"time"
)

var ErrInvalid = errors.New("invalid budget parameters")
var idPattern = regexp.MustCompile("^[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}$")
var moneyPattern = regexp.MustCompile("^[0-9]{1,10}([.][0-9]{1,2})?$")
var fxPattern = regexp.MustCompile("^[0-9]{1,7}([.][0-9]{1,6})?$")

type Change struct {
	Name       string `json:"name,omitempty"`
	Department string `json:"department,omitempty"`
	Email      string `json:"email,omitempty"`
	UID        int64  `json:"uid"`
	Mode       string `json:"mode"`
	Cap        string `json:"cap_cny"`
	Rate       string `json:"cny_per_usd"`
	From       string `json:"effective_from_date"`
	Version    int64  `json:"expected_version"`
	Operation  string `json:"operation_id"`
	Actor      int64  `json:"actor_id"`
	Reason     string `json:"reason"`
	Disabled   *bool  `json:"disabled,omitempty"`
}

func (s *Store) Update(ctx context.Context, c Change) (json.RawMessage, error) {
	return s.update(ctx, c, false)
}

func (s *Store) update(ctx context.Context, c Change, background bool) (json.RawMessage, error) {
	day := Today()
	if c.Actor <= 0 || !idPattern.MatchString(c.Operation) || strings.TrimSpace(c.Reason) == "" || len(c.Reason) > 1000 {
		return nil, ErrInvalid
	}
	if c.UID < 0 || c.Disabled == nil && (c.Name != "" || c.Email != "" || c.Department != "") {
		return nil, ErrInvalid
	}
	if c.UID == 0 {
		if !fxPattern.MatchString(c.Rate) || strings.Trim(c.Rate, "0.") == "" || c.From != day && c.From != time.Now().In(Zone).AddDate(0, 0, 1).Format(time.DateOnly) {
			return nil, ErrInvalid
		}
	} else if c.Disabled == nil {
		switch c.Mode {
		case "limited":
			if !moneyPattern.MatchString(c.Cap) || strings.Trim(c.Cap, "0.") == "" {
				return nil, ErrInvalid
			}
		case "paused", "unlimited":
			if c.Cap != "" {
				return nil, ErrInvalid
			}
		default:
			return nil, ErrInvalid
		}
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer rollbackTx(tx)
	if background {
		// Do not let one busy account exhaust the whole recovery pass.
		acquired, err := tryUserLock(ctx, tx, c.UID)
		if err != nil {
			return nil, err
		}
		if !acquired {
			return nil, ErrBusy
		}
		// The last outstanding charge can settle between selection and the
		// user lock. Decide whether to pause only from the locked state.
		var expired bool
		err = tx.QueryRowContext(ctx, `SELECT drain_until<=now() AND
            (EXISTS(SELECT 1 FROM yms_budget_inflight i WHERE i.uid=p.uid) OR yms_budget_unposted(p.uid,$3))
            FROM yms_budget_policy p WHERE uid=$1 AND draining=$2`, c.UID, c.Operation, day).Scan(&expired)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrConflict
		}
		if err != nil {
			return nil, err
		}
		if expired {
			c.Mode, c.Cap, c.Operation, c.Reason = "paused", "", "timeout-"+uuid.NewString(), "Drain timeout: "+c.Operation
		}
	} else if err = lock(ctx, tx, c.UID); err != nil {
		return nil, err
	}
	raw, _ := json.Marshal(c)
	var result json.RawMessage
	var match bool
	err = tx.QueryRowContext(ctx, "SELECT payload=$2::jsonb,result FROM yms_budget_operations WHERE id=$1", c.Operation, string(raw)).Scan(&match, &result)
	if err == nil {
		if !match {
			return nil, ErrConflict
		}
		return result, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	var version int64
	if c.UID == 0 {
		err = tx.QueryRowContext(ctx, `INSERT INTO yms_budget_fx(effective,rate) SELECT $1::date,$2::numeric WHERE (SELECT coalesce(max(version),0) FROM yms_budget_fx)=$3 AND ($1::date>$4::date OR NOT EXISTS(SELECT 1 FROM yms_budget_fx)) RETURNING version`, c.From, c.Rate, c.Version, day).Scan(&version)
	} else {
		if _, err = tx.ExecContext(ctx, "INSERT INTO yms_budget_policy(uid) VALUES($1) ON CONFLICT DO NOTHING", c.UID); err != nil {
			return nil, err
		}
		if c.Disabled != nil {
			if err = syncIdentity(ctx, tx, c); err != nil {
				return nil, err
			}
			err = tx.QueryRowContext(ctx, "UPDATE yms_budget_policy SET disabled=$2,cap=CASE WHEN draining IS NULL THEN cap END,mode=CASE WHEN draining IS NOT NULL THEN 'paused' ELSE mode END,draining=NULL,drain_change=NULL,drain_until=NULL,version=version+1 WHERE uid=$1 AND version=$3 AND ($2 OR draining IS NULL) RETURNING version", c.UID, *c.Disabled, c.Version).Scan(&version)
		} else {
			if c.Mode == "limited" {
				versionID, e := fx(ctx, tx, day)
				if e != nil {
					return nil, e
				}
				if versionID == 0 {
					return nil, ErrPrice
				}
				// During initial FX setup this user's earlier unlimited calls may already
				// have a known USD charge. Convert only today's entries under the user lock.
				// A missing price (NULL USD) remains unresolved for an audited correction.
				if err = convertDay(ctx, tx, c.UID, day, versionID); err != nil {
					return nil, err
				}
				// Block new unlimited admissions, then retry this same intent after all
				// active leases and durable, unposted liabilities have cleared.
				tag, e := tx.ExecContext(ctx, `UPDATE yms_budget_policy SET draining=$2,drain_change=$4,drain_until=coalesce(drain_until,now()+interval '15 minutes')
 WHERE uid=$1 AND version=$3 AND (draining IS NULL OR (draining=$2 AND drain_change=$4::jsonb))
 AND (EXISTS(SELECT 1 FROM yms_budget_inflight WHERE uid=$1) OR yms_budget_unposted($1,$5))`, c.UID, c.Operation, c.Version, string(raw), day)
				if e != nil {
					return nil, e
				}
				if n, _ := tag.RowsAffected(); n > 0 {
					if err = tx.Commit(); err != nil {
						return nil, err
					}
					return nil, ErrBusy
				}

			}
			err = tx.QueryRowContext(ctx, `UPDATE yms_budget_policy SET draining=NULL,drain_change=NULL,drain_until=NULL,mode=$2,cap=nullif($3,'')::numeric,version=version+1 WHERE uid=$1 AND version=$4 AND (draining IS DISTINCT FROM $5 OR drain_change=$6::jsonb)
 AND ($2<>'limited' OR (NOT EXISTS(SELECT 1 FROM yms_budget_inflight WHERE uid=$1) AND NOT yms_budget_unposted($1,$7)))
 RETURNING version`, c.UID, c.Mode, c.Cap, c.Version, c.Operation, string(raw), day).Scan(&version)
			if err == nil {
				err = Notify(ctx, tx, c.UID, day)
			}
		}
	}
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrConflict
	}
	if err != nil {
		return nil, err
	}
	result, _ = json.Marshal(map[string]any{"version": version, "operation_id": c.Operation, "uid": c.UID})
	if _, err = tx.ExecContext(ctx, "INSERT INTO yms_budget_operations(id,uid,payload,result) VALUES($1,$2,$3,$4)", c.Operation, c.UID, string(raw), string(result)); err != nil {
		return nil, err
	}
	return result, tx.Commit()
}

func (s *Store) Read(ctx context.Context, kind string, uid int64, from, to, op string, offset int) (json.RawMessage, error) {
	var q string
	var args []any
	day := Today()
	switch kind {
	case "budget-operations":
		q = "SELECT result FROM yms_budget_operations WHERE id=$1"
		args = []any{op}
	case "budget-fx":
		q = `SELECT json_build_object('version',coalesce(max(version),0),'today',(array_agg(rate::text ORDER BY effective DESC,version DESC) FILTER(WHERE effective<=$1))[1],'next',(array_agg(rate::text ORDER BY effective DESC,version DESC) FILTER(WHERE effective>$1))[1],'day',$1::date) FROM yms_budget_fx`
		args = []any{day}
	case "daily-budget", "daily-budgets":
		q = `WITH ids AS (SELECT uid FROM yms_budget_policy UNION SELECT uid FROM yms_budget_daily WHERE day=$1 UNION SELECT $2::bigint)
 SELECT coalesce(json_agg(x),'[]') FROM (SELECT i.uid,coalesce(p.mode,'unlimited') mode,(p.draining IS NOT NULL) draining,p.cap::text cap_cny,coalesce(p.disabled,false) disabled,
 (coalesce(p.mode,'unlimited')='limited' AND (yms_budget_unposted(i.uid,$1) OR yms_budget_review_required(i.uid,$1))) settlement_blocked,
 coalesce(p.version,0) version,coalesce(d.spent,0)::text spent_cny,coalesce(h.r,0)::text reserved_cny,coalesce(d.alerts,0) alerts,$1::date billing_date
 FROM ids i LEFT JOIN yms_budget_policy p USING(uid) LEFT JOIN yms_budget_daily d ON d.uid=i.uid AND d.day=$1
 LEFT JOIN (SELECT uid,sum(reserved) r FROM yms_budget_entries WHERE day=$1 AND state='held' AND lease>now() GROUP BY uid) h ON h.uid=i.uid WHERE i.uid>0 AND ($2=0 OR i.uid=$2))x`
		args = []any{day, uid}
	case "budget-events":
		q = `SELECT coalesce(json_agg(x),'[]') FROM (SELECT id,uid,day,levels,spent::text,cap::text,reserved::text,created_at FROM yms_budget_events WHERE acked_at IS NULL ORDER BY id LIMIT 100)x`
	case "usage-rollups", "usage-entries", "usage-changes":
		a, e := time.Parse(time.DateOnly, from)
		b, f := time.Parse(time.DateOnly, to)
		if e != nil || f != nil || a.After(b) || to > day || from < time.Now().In(Zone).AddDate(0, 0, -89).Format(time.DateOnly) || offset < 0 {
			return nil, ErrInvalid
		}
		args = []any{from, to, uid, offset}
		if kind == "usage-rollups" || kind == "usage-changes" {
			filter := " ORDER BY day,uid,client,model LIMIT 500 OFFSET $4"
			if kind == "usage-changes" {
				filter = " AND dirty ORDER BY revision LIMIT 500 OFFSET $4"
			}
			q = `SELECT coalesce(json_agg(x),'[]') FROM (SELECT uid,day,client,model,calls,uncached,cached,written,output,CASE WHEN unresolved<calls THEN cost::text END cost_cny,unresolved,revision FROM yms_budget_rollup WHERE day BETWEEN $1 AND $2 AND ($3::bigint=0 OR uid=$3)` + filter + ")x"
		} else {
			if uid < 1 || offset != 0 {
				return nil, ErrInvalid
			}
			// Pin the upper bound to the last returned tuple. The boundary
			// remains valid even if that reservation has since been released.
			args = args[:3]
			boundary := ""
			if op != "" {
				micros, id, found := strings.Cut(op, "_")
				stamp, parseErr := strconv.ParseInt(micros, 10, 64)
				if !found || parseErr != nil || len(micros) != 16 || stamp <= 0 || len(id) != 36 || uuid.Validate(id) != nil {
					return nil, ErrInvalid
				}
				boundary = " AND (admitted,id)<($4::timestamptz,$5::uuid)"
				args = append(args, time.UnixMicro(stamp), id)
			}
			q = `SELECT coalesce(json_agg(x),'[]') FROM (
 SELECT admitted,day,client,model,uncached,cached,written,output,cny::text cost_cny,
 CASE WHEN state='held' AND lease<=now() THEN 'unknown' ELSE state END state,
 CASE WHEN row_number() OVER w=100 AND lead(id) OVER w IS NOT NULL
 THEN (extract(epoch FROM admitted)*1000000)::bigint::text||'_'||id::text END AS cursor
 FROM (SELECT * FROM yms_budget_entries WHERE day BETWEEN $1 AND $2 AND uid=$3` + boundary + `
 ORDER BY admitted DESC,id DESC LIMIT 101) page
 WINDOW w AS (ORDER BY admitted DESC,id DESC) ORDER BY admitted DESC,id DESC LIMIT 100)x`
		}
	default:
		return nil, ErrInvalid
	}
	var result json.RawMessage
	err := s.DB.QueryRowContext(ctx, q, args...).Scan(&result)
	return result, err
}

// ResumeDrains finishes committed intents even when the management client
// disappears. An overlong active request must never reopen unlimited access.
func (s *Store) ResumeDrains(ctx context.Context) error {
	rows, err := s.DB.QueryContext(ctx, `SELECT drain_change FROM yms_budget_policy p
 CROSS JOIN LATERAL (SELECT EXISTS(SELECT 1 FROM yms_budget_inflight i WHERE i.uid=p.uid) OR yms_budget_unposted(p.uid,$1) active) q
 WHERE draining IS NOT NULL AND (NOT active OR drain_until<=now()) ORDER BY drain_until LIMIT 100`, Today())
	if err != nil {
		return err
	}
	defer closeRows(rows)
	var changes []Change
	for rows.Next() {
		var raw []byte
		if err = rows.Scan(&raw); err != nil {
			return err
		}
		var c Change
		if err = json.Unmarshal(raw, &c); err != nil {
			return err
		}
		changes = append(changes, c)
	}
	if err = rows.Err(); err != nil {
		return err
	}
	var failures []error
	for _, c := range changes {
		if ctx.Err() != nil {
			return errors.Join(ctx.Err(), errors.Join(failures...))
		}
		item, cancel := context.WithTimeout(ctx, time.Second)
		_, err = s.update(item, c, true)
		cancel()
		if err != nil && !errors.Is(err, ErrBusy) && !errors.Is(err, ErrConflict) {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}

// ClaimEvents leases deliveries without acknowledging them. A failed consumer
// can retry, but an entire failing page cannot hide newer events indefinitely.
func (s *Store) ClaimEvents(ctx context.Context) (json.RawMessage, error) {
	var out json.RawMessage
	err := s.DB.QueryRowContext(ctx, `WITH due AS (
 SELECT id FROM yms_budget_events WHERE acked_at IS NULL AND (retry_after IS NULL OR retry_after<=now())
 ORDER BY coalesce(retry_after,created_at),id LIMIT 100 FOR UPDATE SKIP LOCKED),
 claimed AS (
 UPDATE yms_budget_events e SET attempts=attempts+1,claim_id=$1,
 retry_after=now()+make_interval(mins=>least(60,1<<least(attempts,6)))
 FROM due WHERE e.id=due.id
 RETURNING e.id,e.uid,e.day,e.levels,e.spent::text,e.cap::text,e.reserved::text,e.created_at,e.attempts,e.claim_id)
 SELECT coalesce(json_agg(c ORDER BY c.id),'[]') FROM claimed c`, uuid.NewString()).Scan(&out)
	return out, err
}
