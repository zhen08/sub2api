package handler

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/assistantwire"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ip"
	middleware2 "github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
)

// AssistantAuth precedes API-key authentication. Only this middleware can
// establish a control context, never a path or a client-supplied marker.
func AssistantAuth(g *assistantwire.Gate, stores ...*sql.DB) gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Header("Cache-Control", "no-store")
		ip.SetForwardedIPSettings(c, false, nil)
		ctx, err := g.Authenticate(c.Request, c.Param("sendID"))
		if err != nil {
			c.AbortWithStatus(http.StatusForbidden)
			return
		}
		// Verify the original bytes before generic middleware can strip a BOM.
		if !assistantwire.Control(ctx) {
			call := assistantwire.From(ctx)
			raw, err := io.ReadAll(io.LimitReader(c.Request.Body, assistantwire.MaxBody+1))
			if err != nil || !call.BodyOK(raw) {
				c.AbortWithStatus(http.StatusBadRequest)
				return
			}
			c.Request.Body = io.NopCloser(bytes.NewReader(raw))
		}
		if call := assistantwire.From(ctx); call.Employee != 0 {
			if len(stores) != 1 || call.BindEmployee(ctx, stores[0], c.Request) != nil {
				c.AbortWithStatus(http.StatusForbidden)
				return
			}
		}
		c.Request = c.Request.WithContext(ctx)
		c.Next()
	}
}

// AssistantRequest is used only on the three private routes. No inference
// result is released until the matching daily settlement and idempotency record exist.
// In simple mode these prove budget accounting, never a wallet debit.
func (h *OpenAIGatewayHandler) AssistantRequest(db *sql.DB) gin.HandlerFunc {
	return func(c *gin.Context) {
		ctx := c.Request.Context()
		call := assistantwire.From(ctx)
		key, ok := middleware2.GetAPIKeyFromContext(c)
		if call == nil || db == nil || !ok || key.User == nil || key.User.Source != service.YunMoStarSource ||
			key.ID != call.Route.KeyID || key.GroupID == nil || *key.GroupID != call.Route.GroupID ||
			key.Group == nil || key.Group.ID != call.Route.GroupID || key.Group.Platform != call.Route.Platform ||
			key.User.ID != key.UserID || !key.AllowsPlatform(service.PlatformOpenAI) {
			c.AbortWithStatus(http.StatusForbidden)
			return
		}
		uid, err := strconv.ParseInt(key.User.SourceID, 10, 64)
		if err != nil || uid <= 0 || (call.Employee != 0 && uid != call.Employee) || strconv.FormatInt(uid, 10) != key.User.SourceID {
			c.AbortWithStatus(http.StatusForbidden)
			return
		}
		call.DB, call.UID = db, uid
		if assistantwire.Control(ctx) {
			if c.Request.Method == http.MethodPost {
				if err = call.Seal(ctx, 0); err != nil {
					c.AbortWithStatus(http.StatusServiceUnavailable)
					return
				}
			}
			receipt, err := call.Read(ctx)
			if err != nil {
				assistantFailure(c, err)
				return
			}
			c.JSON(http.StatusOK, receipt)
			return
		}
		if key.Budget == nil || key.Budget.DB != db || !service.HasDailyBudget(ctx) ||
			!key.IsActive() || key.IsExpired() || key.IsQuotaExhausted() {
			c.AbortWithStatus(http.StatusForbidden)
			return
		}
		gatewayID, _ := ctx.Value(ctxkey.ClientRequestID).(string)
		if err = call.Begin(ctx, gatewayID); err != nil {
			assistantFailure(c, err)
			return
		}
		ctx, cancel := context.WithDeadline(ctx, call.Deadline)
		defer cancel()
		c.Request = c.Request.WithContext(ctx)
		out := &assistantBuffer{ResponseWriter: c.Writer, header: make(http.Header), status: http.StatusOK}
		func() {
			defer func() { c.Writer = out.ResponseWriter }()
			c.Writer = out
			if !call.Ready() {
				out.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			h.ChatCompletions(c)
		}()
		save, stop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer stop()
		if err = call.Finish(save, out.status); err != nil {
			assistantFailure(c, err)
			return
		}
		receipt, err := call.Read(save)
		if err != nil {
			assistantFailure(c, err)
			return
		}
		if receipt.Phase == "settled" && out.status == http.StatusOK && out.body.Len() > 0 && ctx.Err() == nil {
			c.Data(http.StatusOK, "application/json", out.body.Bytes())
			return
		}
		status := http.StatusBadGateway
		if receipt.Phase == "sealed_no_send" && receipt.Status >= 400 && receipt.Status < 600 {
			status = receipt.Status
		}
		c.AbortWithStatusJSON(status, receipt)
	}
}

func assistantFailure(c *gin.Context, err error) {
	switch {
	case errors.Is(err, sql.ErrNoRows):
		c.AbortWithStatus(http.StatusNotFound)
	case errors.Is(err, assistantwire.ErrConflict):
		c.AbortWithStatus(http.StatusConflict)
	default:
		c.AbortWithStatus(http.StatusServiceUnavailable)
	}
}

// The admitted route is non-streaming. Do not copy upstream headers, raw
// errors or provisional writes into the client response.
type assistantBuffer struct {
	gin.ResponseWriter
	body    bytes.Buffer
	header  http.Header
	status  int
	written bool
}

func (w *assistantBuffer) Header() http.Header { return w.header }
func (w *assistantBuffer) Status() int         { return w.status }
func (w *assistantBuffer) Size() int {
	if !w.written {
		return -1
	}
	return w.body.Len()
}
func (w *assistantBuffer) Written() bool { return w.written }
func (w *assistantBuffer) WriteHeader(s int) {
	if !w.written {
		w.status = s
	}
}
func (w *assistantBuffer) WriteHeaderNow()             { w.written = true }
func (w *assistantBuffer) Write(b []byte) (int, error) { w.written = true; return w.body.Write(b) }
func (w *assistantBuffer) WriteString(s string) (int, error) {
	w.written = true
	return w.body.WriteString(s)
}
func (w *assistantBuffer) Flush() {}
