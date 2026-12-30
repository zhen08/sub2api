package middleware

import (
	"github.com/Wei-Shaw/sub2api/internal/aibudget"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"strconv"
	"strings"
)

const BudgetLocalModelsOnly = "ym_budget_local_models_only"

func attachBudget(c *gin.Context, s *aibudget.Store, k *service.APIKey) (*service.APIKey, bool) {
	if k.User.Source != service.YunMoStarSource && k.Source != service.YunMoStarSource {
		return k, true
	}
	deny := func(status int, code string) (*service.APIKey, bool) {
		AbortWithError(c, status, code, code)
		return nil, false
	}
	uid, err := strconv.ParseInt(k.User.SourceID, 10, 64)
	if err != nil || uid <= 0 || strconv.FormatInt(uid, 10) != k.User.SourceID || k.User.Source != service.YunMoStarSource || (k.Source == service.YunMoStarSource && k.SourceID == "") {
		return deny(503, "budget_identity_unavailable")
	}
	if k.Source == service.YunMoStarSource {
		for _, tag := range k.Tags {
			if strings.HasPrefix(tag, "uid:") && strings.TrimPrefix(tag, "uid:") != k.User.SourceID {
				return deny(503, "budget_identity_conflict")
			}
		}
	}
	mode, err := s.Policy(c.Request.Context(), uid)
	if err != nil {
		return deny(503, "budget_unavailable")
	}
	if mode == "disabled" {
		return deny(403, "account_disabled")
	}
	p := c.Request.URL.Path
	if c.Request.Method == "GET" && (c.FullPath() == "/v1/models/:model" || p == "/api/v1/models" || p == "/claude/v1/models" || p == "/openai/v1/models" || p == "/claude/v1/usage" || p == "/openai/v1/usage" || p == "/v1/usage" || p == "/v1/models" || p == "/models" || p == "/backend-api/codex/models") {
		if mode != "unlimited" {
			c.Set(BudgetLocalModelsOnly, true)
		}
		return k, true
	}
	if mode == "draining" {
		return deny(429, "user_daily_budget_busy")
	}
	if mode == "paused" {
		return deny(403, "user_daily_budget_paused")
	}
	platform := budgetPlatform(c.Request.Method, p)
	if platform == "" {
		if mode != "unlimited" {
			return deny(403, "budget_unsupported_operation")
		}
		return k, true
	}
	if !k.AllowsPlatform(platform) {
		return deny(403, "budget_platform_denied")
	}
	local := *k
	local.Budget = s
	c.Request = c.Request.WithContext(service.WithDailyBudget(c.Request.Context()))
	return &local, true
}
func budgetPlatform(method, path string) string {
	// The Responses wildcard accepts a trailing slash. Match its canonical
	// endpoint without treating arbitrary child paths as supported operations.
	switch strings.TrimSpace(strings.TrimRight(strings.TrimSpace(path), "/")) {
	case "/responses/compact", "/v1/responses/compact", "/openai/v1/responses/compact", "/backend-api/codex/responses/compact":
		if method == "POST" {
			return service.PlatformOpenAI
		}
	case "/responses", "/v1/responses", "/backend-api/codex/responses", "/openai/v1/responses":
		if method == "GET" || method == "POST" {
			return service.PlatformOpenAI
		}
	case "/internal/assistant/v1/chat/completions", "/api/v1/chat/completions", "/chat/completions", "/v1/chat/completions", "/openai/v1/chat/completions":
		if method == "POST" {
			return service.PlatformOpenAI
		}
	case "/gemini-cli/api/v1/messages":
		if method == "POST" {
			return service.PlatformGemini
		}
	case "/antigravity/api/v1/messages", "/antigravity/v1/messages", "/messages", "/v1/messages", "/api/v1/messages", "/claude/v1/messages":
		if method == "POST" {
			return service.YunMoStarPermissionClaude
		}
	default:
		if method == "POST" && (strings.HasPrefix(path, "/v1beta/models/") || strings.HasPrefix(path, "/gemini/v1beta/models/") || strings.HasPrefix(path, "/antigravity/v1beta/models/")) && (strings.HasSuffix(path, ":generateContent") || strings.HasSuffix(path, ":streamGenerateContent")) {
			return service.PlatformGemini
		}
	}
	return ""
}
