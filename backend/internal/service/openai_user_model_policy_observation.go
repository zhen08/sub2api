package service

import (
	"context"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
	"sync"
)

type userModelDispatchKey struct{}
type userModelDispatchObservation struct {
	mu         sync.Mutex
	model      string
	rewritten  bool
	restricted bool
}

// Dispatch observation is per invocation, not a cached authorization decision.
// It survives context detachment and allows final-gate rewrites to update the
// result used by scheduling, usage and billing after protocol conversion.
func beginUserModelDispatch(ctx context.Context, c *gin.Context) (context.Context, func(*OpenAIForwardResult)) {
	observation := &userModelDispatchObservation{}
	ctx = context.WithValue(ctx, userModelDispatchKey{}, observation)
	return ctx, func(result *OpenAIForwardResult) {
		observation.mu.Lock()
		model := observation.model
		rewritten := observation.rewritten
		restricted := observation.restricted
		observation.mu.Unlock()
		if model == "" {
			return
		}
		SetOpsUpstreamModel(c, model)
		if result != nil {
			result.UpstreamModel = model
			if restricted && result.ImageCount == 0 {
				result.UserPolicyBillingModel = model
			}
			if rewritten && result.ImageCount == 0 {
				result.BillingModel = model
			}
		}
	}
}
func observeUserModelDispatch(ctx context.Context, before, after []byte, level string) {
	original := gjson.GetBytes(before, "model").String()
	actual := gjson.GetBytes(after, "model").String()
	if actual == "" {
		return
	}
	if observation, ok := ctx.Value(userModelDispatchKey{}).(*userModelDispatchObservation); ok {
		observation.mu.Lock()
		observation.model = actual
		// Earlier protocol/turn normalization may already have applied the cap.
		// Restricted tier billing must still use the dispatched model, not fall
		// back to the original higher-tier request. Non-GPT billing is untouched.
		restrictedTier := restrictedDailyTier(level, actual)
		observation.restricted = restrictedTier
		observation.rewritten = original != actual || restrictedTier
		observation.mu.Unlock()
	}
}

func restrictedDailyTier(level, actual string) bool {
	restrictedTier := (level == "terra" || level == "luna") &&
		(actual == "gpt-6.1-terra" || actual == "gpt-6.1-sol" || actual == "gpt-6-sol" || actual == "gpt-6-luna" || actual == "gpt-5.6-luna")
	restrictedTier = restrictedTier || (level == "sol" && actual == "gpt-6.2-sol")
	return restrictedTier
}
