package admin

import (
	"database/sql"
	"encoding/json"
	"errors"
	"github.com/Wei-Shaw/sub2api/internal/aibudget"
	"github.com/Wei-Shaw/sub2api/internal/pkg/response"
	"github.com/gin-gonic/gin"
	"github.com/lib/pq"
	"strconv"
	"strings"
)

func (h *YunMoStarIntegrationHandler) Budget(c *gin.Context) {
	s := h.service.BudgetStore()
	if s == nil {
		c.AbortWithStatus(503)
		return
	}
	ctx := c.Request.Context()
	kind := c.FullPath()[strings.LastIndex(c.FullPath(), "/")+1:]
	var uid int64
	var err error
	if id := c.Param("uid"); id != "" {
		uid, err = strconv.ParseInt(id, 10, 64)
		if err != nil || uid < 1 {
			c.AbortWithStatus(400)
			return
		}
	}
	var out any
	switch c.Request.Method {
	case "GET":
		if kind == ":id" {
			kind = "budget-operations"
		}
		off, e := strconv.Atoi(c.DefaultQuery("offset", "0"))
		if e != nil {
			c.AbortWithStatus(400)
			return
		}
		key := c.Param("id")
		if kind == "usage-entries" {
			key = c.Query("cursor")
		}
		out, err = s.Read(ctx, kind, uid, c.Query("from"), c.Query("to"), key, off)
	case "PUT":
		var input aibudget.Change
		if c.ShouldBindJSON(&input) != nil || (kind == "identity") != (input.Disabled != nil) {
			c.AbortWithStatus(400)
			return
		}
		input.UID = uid
		out, err = s.Update(ctx, input)
		if err == nil && input.Disabled != nil {
			h.service.InvalidateBudgetIdentity(ctx, uid)
		}
	case "POST":
		if kind == "claim" {
			out, err = s.ClaimEvents(ctx)
			break
		}
		if kind == "relay-bindings" {
			type binding struct {
				External string `json:"external_id"`
				UID      int64  `json:"uid"`
				Client   string `json:"client"`
			}
			var bindings []binding
			if c.ShouldBindJSON(&bindings) != nil || len(bindings) == 0 || len(bindings) > 500 {
				c.AbortWithStatus(400)
				return
			}
			seen := make(map[string]binding)
			unique := bindings[:0]
			for _, b := range bindings {
				b.External = strings.TrimSpace(b.External)
				switch b.Client {
				case "claude_code", "codex", "gemini", "deepseek":
				default:
					c.AbortWithStatus(400)
					return
				}
				if prev, ok := seen[b.External]; ok {
					if prev != b {
						c.AbortWithStatus(409)
						return
					}
					continue
				}
				seen[b.External] = b
				unique = append(unique, b)
				if len(b.External) == 0 || len(b.External) > 255 || b.UID < 1 {
					c.AbortWithStatus(400)
					return
				}
			}
			tx, e := s.DB.BeginTx(ctx, nil)
			if e != nil {
				err = e
				break
			}
			defer func() { _ = tx.Rollback() }()
			raw, _ := json.Marshal(unique)
			var n int
			err = tx.QueryRowContext(ctx, `WITH incoming AS (SELECT * FROM jsonb_to_recordset($1) AS x(external_id text, uid bigint, client text)),
 accepted AS (INSERT INTO yms_budget_clients AS b SELECT * FROM incoming ORDER BY external_id
 ON CONFLICT(external_id) DO UPDATE SET client=excluded.client WHERE b.uid=excluded.uid AND b.client=excluded.client RETURNING 1)
 SELECT count(*) FROM accepted`, string(raw)).Scan(&n)
			if err == nil && n != len(unique) {
				err = aibudget.ErrConflict
			}
			if err == nil {
				err = tx.Commit()
			}
			out = n
			break
		}
		var ack struct {
			IDs       []int64 `json:"ids"`
			Unstarted []int64 `json:"unstarted"`
			Claim     string  `json:"claim_id"`
		}
		if c.ShouldBindJSON(&ack) != nil || len(ack.IDs) > 500 || len(ack.Unstarted) > 100 {
			c.AbortWithStatus(400)
			return
		}
		if strings.HasSuffix(c.FullPath(), "/usage-changes/ack") {
			_, err = s.DB.ExecContext(ctx, "UPDATE yms_budget_rollup SET dirty=false WHERE dirty AND revision=ANY($1)", pq.Array(ack.IDs))
		} else {
			// Only the current lease can return an unattempted item. A delayed
			// ACK may confirm a durable insert, never undo a newer claim.
			_, err = s.DB.ExecContext(ctx, `UPDATE yms_budget_events
                SET acked_at=CASE WHEN id=ANY($1) THEN now() END,
                    retry_after=CASE WHEN id=ANY($1) THEN NULL ELSE now() END,
                    attempts=CASE WHEN id=ANY($1) THEN attempts ELSE greatest(attempts-1,0) END,
                    claim_id=NULL
                WHERE acked_at IS NULL AND (id=ANY($1) OR (id=ANY($2) AND claim_id::text=$3))`,
				pq.Array(ack.IDs), pq.Array(ack.Unstarted), ack.Claim)
		}
		out = true
	}
	switch {
	case err == nil:
		response.Success(c, out)
	case errors.Is(err, sql.ErrNoRows):
		c.AbortWithStatus(404)
	case errors.Is(err, aibudget.ErrConflict):
		c.AbortWithStatus(409)
	case errors.Is(err, aibudget.ErrInvalid), errors.Is(err, aibudget.ErrPrice):
		c.AbortWithStatus(422)
	default:
		_ = c.Error(err)
		c.AbortWithStatus(503)
	}
}
