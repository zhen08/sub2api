package routes

import (
	"log"

	"github.com/Wei-Shaw/sub2api/internal/assistantwire"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/handler"
	pkghttputil "github.com/Wei-Shaw/sub2api/internal/pkg/httputil"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
)

// AssistantGateway owns a separate router. The public server never registers
// these routes, even if another component terminates TLS on its behalf.
type AssistantGateway struct {
	router *gin.Engine
}

func NewAssistantGateway(cfg *config.Config, h *handler.Handlers, auth middleware.APIKeyAuthMiddleware,
	keys *service.APIKeyService, settings *service.SettingService) *AssistantGateway {
	gate, err := assistantwire.Load()
	if err != nil {
		log.Print("Assistant gateway disabled due to invalid configuration")
		return nil
	}
	if gate == nil {
		return nil
	}
	if cfg == nil || cfg.RunMode != config.RunModeSimple || keys == nil || keys.Budget == nil ||
		keys.Budget.DB == nil || auth == nil || h == nil || h.OpenAIGateway == nil {
		log.Print("Assistant gateway disabled: requires simple mode and daily budgeting")
		return nil
	}
	r := gin.New()
	if err := r.SetTrustedProxies(nil); err != nil {
		log.Print("Assistant gateway disabled: cannot disable trusted proxies")
		return nil
	}
	r.Use(middleware.Recovery())
	maxBody := int64(assistantwire.MaxBody)
	for _, limit := range []int64{cfg.Gateway.MaxBodySize, cfg.Server.MaxRequestBodySize} {
		if limit > 0 && limit < maxBody {
			maxBody = limit
		}
	}
	limit := middleware.RequestBodyLimit(maxBody, pkghttputil.NewBodyMemoryBudget(cfg.Gateway.RequestBodyMemoryBudgetBytes))
	assistant := r.Group(assistantwire.Prefix, limit, handler.AssistantAuth(gate, keys.Budget.DB), middleware.ClientRequestID(),
		handler.InboundEndpointMiddleware(), gin.HandlerFunc(auth))
	run := h.OpenAIGateway.AssistantRequest(keys.Budget.DB)
	assistant.GET("/sends/:sendID", run)
	assistant.POST("/sends/:sendID/seal", run)
	assistant.POST("/chat/completions", middleware.GroupModelAllowlist(), middleware.RejectConflictingRequestFields(),
		middleware.RequireGroupAssignment(settings, middleware.AnthropicErrorWriter), run)
	return &AssistantGateway{router: r}
}

func (g *AssistantGateway) ListenTLS() (func(), error) {
	return assistantwire.ListenTLS(g.router)
}
