package assistantwire

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/google/uuid"
)

const insertSend = `INSERT INTO yms_assistant_sends AS s
(send_id,gateway_id,uid,key_id,account_id,model,epoch,request_digest,phase,reason,status)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) `

// Begin never resumes another worker. A lost commit acknowledgement can only
// leave a pending row that must be looked up and (if still pending) sealed.
func (c *Call) Begin(ctx context.Context, gatewayID string) error {
	if !canonicalUUID(gatewayID) || c.control {
		return ErrDenied
	}
	res, err := c.DB.ExecContext(ctx, insertSend+`ON CONFLICT(send_id) DO NOTHING`,
		c.SendID, gatewayID, c.UID, c.Route.KeyID, c.Route.AccountID, c.Model, c.Epoch, c.Digest, "pending", "pending", 0)
	if err != nil {
		return err
	}
	if n, e := res.RowsAffected(); e != nil || n != 1 {
		return ErrConflict
	}
	c.GatewayID = gatewayID
	return nil
}

// Seal also creates a tombstone for an absent send, fencing requests delayed
// in transit. A sender and a sealer contend on the same primary key.
func (c *Call) Seal(ctx context.Context, status int) error {
	reason := "sealed"
	if !c.control {
		reason = "blocked"
		if (c.LocalReason == "local_capacity" && status == 429) || (c.LocalReason == "local_unavailable" && status == 503) {
			reason = c.LocalReason
		}
	}
	_, err := c.DB.ExecContext(ctx, insertSend+`ON CONFLICT(send_id) DO UPDATE
 SET phase='sealed_no_send',reason=excluded.reason,status=excluded.status,changed_at=clock_timestamp()
 WHERE s.phase='pending' AND s.uid=excluded.uid AND s.key_id=excluded.key_id AND
 s.model=excluded.model AND s.epoch=excluded.epoch AND s.request_digest=excluded.request_digest`,
		c.SendID, uuid.NewString(), c.UID, c.Route.KeyID, c.Route.AccountID, c.Model, c.Epoch, c.Digest, "sealed_no_send", reason, status)
	return err
}

func (c *Call) arm(ctx context.Context) error {
	t := c.Ticket
	if c.control || !canonicalUUID(c.GatewayID) || t == nil || !t.Held || t.Dispatched == nil ||
		t.UID != c.UID || t.Key != c.Route.KeyID || t.Requested != c.Model || time.Until(c.Deadline) <= 8*time.Second {
		return ErrDenied
	}
	tx, err := c.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('ym-budget:'||$1::text,0))`, fmt.Sprint(c.UID)); err != nil {
		return err
	}
	// The FK, partial unique index, gate and ticket are committed together. An
	// expired ticket, paused owner, concurrent seal or second dispatch loses.
	if !c.Ready() {
		return ErrDenied
	}
	if c.Employee != 0 {
		if c.Employee != c.UID || t.Client != "project_assistant" {
			return ErrDenied
		}
		var valid bool
		err = tx.QueryRowContext(ctx, `SELECT true FROM api_keys k JOIN users u ON u.id=k.user_id JOIN groups g ON g.id=k.group_id
 WHERE k.id=$1 AND k.group_id=$2 AND u.source='yunmostar' AND u.source_id=$3
 AND k.source='ymp-assistant' AND k.tags @> '["purpose:hermes-assistant-v1"]'::jsonb
 AND k.status='active' AND k.deleted_at IS NULL AND (k.expires_at IS NULL OR k.expires_at>clock_timestamp())
 AND (k.quota=0 OR k.quota_used<k.quota)
 AND u.status='active' AND u.deleted_at IS NULL AND g.status='active' AND g.deleted_at IS NULL
 AND g.platform=$4
 AND ($5 OR (NOT g.is_exclusive AND NOT u.restrict_public_groups) OR EXISTS
 (SELECT FROM user_allowed_groups a WHERE a.user_id=u.id AND a.group_id=g.id))
 AND (NOT $5 OR (g.is_exclusive AND NOT EXISTS(SELECT FROM api_keys other
 WHERE other.group_id=g.id AND other.deleted_at IS NULL AND (other.source IS DISTINCT FROM 'ymp-assistant'
 OR NOT other.tags @> '["purpose:hermes-assistant-v1"]'::jsonb))))
 FOR SHARE OF k,u,g`, c.Route.KeyID, c.Route.GroupID, fmt.Sprint(c.UID), c.Route.Platform, c.Route.Free).Scan(&valid)
		if err != nil || !valid {
			return ErrDenied
		}
	} else if c.Route.Free {
		// The zero price applies to the whole group. Recheck live bindings
		// instead of assuming that an exclusive group has only one key.
		var soleKey bool
		err = tx.QueryRowContext(ctx, `SELECT count(*)=1 AND min(id)=$2
 FROM api_keys WHERE group_id=$1 AND deleted_at IS NULL`, c.Route.GroupID, c.Route.KeyID).Scan(&soleKey)
		if err != nil {
			return err
		}
		if !soleKey {
			return ErrDenied
		}
	}
	attempt := uuid.NewString()
	err = tx.QueryRowContext(ctx, `UPDATE yms_assistant_sends AS s SET phase='armed',reason='in_flight',
  attempt_id=$3,ticket=$4,changed_at=clock_timestamp()
 FROM yms_budget_entries e LEFT JOIN yms_budget_policy p ON p.uid=e.uid
 JOIN yms_budget_daily d ON d.uid=e.uid AND d.day=e.day
 WHERE s.send_id=$1 AND s.gateway_id=$2 AND s.phase='pending'
 AND s.key_id=$5 AND s.uid=$6 AND s.account_id=$7 AND s.model=$8 AND s.epoch=$9 AND s.request_digest=$10
 AND e.id=$4 AND e.key_id=s.key_id AND e.uid=s.uid AND e.requested=s.model
 AND e.day=(clock_timestamp() AT TIME ZONE 'Asia/Shanghai')::date
 AND e.state='held' AND e.lease>clock_timestamp() AND NOT coalesce(p.disabled,false) AND p.draining IS NULL
 AND ((e.reserved>0 AND p.mode='limited' AND d.spent+e.reserved<=p.cap
 AND NOT yms_budget_unposted(e.uid,e.day) AND NOT yms_budget_review_required(e.uid,e.day))
 OR ($15 AND e.client='project_assistant' AND e.reserved=0 AND coalesce(p.mode,'unlimited')='unlimited'))
 AND $11::timestamptz>clock_timestamp()+interval '8 seconds'
 AND ($12::boolean OR ($13::timestamptz<=clock_timestamp() AND clock_timestamp()<$14::timestamptz))
 RETURNING s.attempt_id`, c.SendID, c.GatewayID, attempt, t.ID, c.Route.KeyID, c.UID, c.Route.AccountID, c.Model, c.Epoch, c.Digest, c.Deadline, c.observedAt.IsZero(), c.observedAt, c.expiresAt, c.Employee != 0).Scan(&attempt)
	if err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	t.Dispatched.Add(1)
	c.AttemptID = attempt
	return nil
}

// Save validated usage before calling the ordinary synchronous daily billing
// pipeline. An HTTP status or a usage log alone is never proof of a charge.
func (c *Call) recordMeter(ctx context.Context) error {
	res, err := c.DB.ExecContext(ctx, `UPDATE yms_assistant_sends
 SET status=$3,prompt_tokens=$4,completion_tokens=$5,changed_at=clock_timestamp()
 WHERE send_id=$1 AND attempt_id=$2 AND phase='armed' AND status=0`, c.SendID, c.AttemptID, c.Status, c.Prompt, c.Completion)
	if err != nil {
		return err
	}
	if n, e := res.RowsAffected(); e != nil || n != 1 {
		return ErrConflict
	}
	return nil
}

func (c *Call) Finish(ctx context.Context, status int) error {
	if c.AttemptID == "" {
		// If arm committed but its ACK was lost, this CAS cannot undo it.
		return c.Seal(ctx, status)
	}
	_, err := c.DB.ExecContext(ctx, `UPDATE yms_assistant_sends
 SET phase='unknown',reason='usage_unknown',status=$3,changed_at=clock_timestamp()
 WHERE send_id=$1 AND attempt_id=$2 AND phase='armed'`, c.SendID, c.AttemptID, c.Status)
	return err
}

// Read can finalize a late native settlement after a pending-bill replay.
// It never issues a charge, changes a sealed row or grants a new dispatch.
func (c *Call) Read(ctx context.Context) (Receipt, error) {
	var r Receipt
	var uid, key int64
	err := c.DB.QueryRowContext(ctx, `SELECT send_id,gateway_id,uid,key_id,model,epoch,request_digest,
 phase,reason,coalesce(attempt_id::text,''),status,prompt_tokens,completion_tokens
 FROM yms_assistant_sends WHERE send_id=$1`, c.SendID).Scan(&r.SendID, &r.GatewayID, &uid, &key, &r.Model, &r.Epoch, &r.Digest, &r.Phase, &r.Reason, &r.AttemptID, &r.Status, &r.Prompt, &r.Completion)
	if err != nil {
		return Receipt{}, err
	}
	if uid != c.UID || key != c.Route.KeyID || c.Model != r.Model || c.Epoch != r.Epoch || c.Digest != r.Digest {
		return Receipt{}, ErrConflict
	}
	if r.Phase == "pending" {
		r.Phase = "unknown"
	}
	r.Total = r.Prompt + r.Completion
	if (r.Phase == "armed" || r.Phase == "unknown") && r.Status == 200 && r.Prompt > 0 && r.Completion > 0 {
		err = c.DB.QueryRowContext(ctx, `UPDATE yms_assistant_sends AS s
 SET phase='settled',reason='settled',changed_at=clock_timestamp()
 FROM yms_budget_entries e
 WHERE s.send_id=$1 AND s.attempt_id=$2 AND s.phase IN ('armed','unknown','settled')
 AND e.id=s.ticket AND e.uid=s.uid AND e.key_id=s.key_id AND e.requested=s.model
 AND e.state='settled' AND e.model=s.model AND NOT e.meter_missing AND NOT e.needs_review
 AND (($3 AND s.model=$4 AND e.usd=0 AND e.cny=0)
   OR (NOT $3 AND s.model<>$4 AND e.usd>0 AND e.cny>0))
 AND e.uncached+e.cached+e.written=s.prompt_tokens AND e.output=s.completion_tokens
 AND (EXISTS(SELECT FROM usage_billing_dedup b WHERE b.api_key_id=s.key_id AND b.request_id='client:'||s.gateway_id::text)
 OR EXISTS(SELECT FROM usage_billing_dedup_archive b WHERE b.api_key_id=s.key_id AND b.request_id='client:'||s.gateway_id::text))
 RETURNING s.phase,s.reason`, r.SendID, r.AttemptID, c.Route.Free, SparkModel).Scan(&r.Phase, &r.Reason)
		if err != nil && err != sql.ErrNoRows {
			return Receipt{}, err
		}
	}
	return r, nil
}
