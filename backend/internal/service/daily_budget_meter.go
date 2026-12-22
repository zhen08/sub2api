package service

import (
	"strings"

	"github.com/tidwall/gjson"
)

// Zero and absent counters have different meanings. Keep the evidence in the
// internal usage value until the daily charge is built, without changing JSON.
func meterCount(v gjson.Result) bool {
	return v.Type == gjson.Number && v.Int() >= 0 && float64(v.Int()) == v.Float()
}

func anthropicInputPresent(node gjson.Result) bool {
	return meterCount(node.Get("input_tokens")) || meterCount(node.Get("prompt_tokens")) ||
		meterCount(node.Get("prompt_cache_miss_tokens"))
}

func (u *ClaudeUsage) checkAnthropicMeter(body []byte) {
	node := gjson.GetBytes(body, "usage")
	out := node.Get("output_tokens")
	u.incompleteMeter = !anthropicInputPresent(node) || !meterCount(out) ||
		(out.Int() == 0 && gjson.GetBytes(body, "content.0").Exists())
}

// message_start may report a positive *initial* output count. Only a later
// cumulative message_delta covers the generated content.
func (u *ClaudeUsage) observeAnthropicMeter(frame gjson.Result) {
	switch frame.Get("type").String() {
	case "message_start":
		u.meterInput = anthropicInputPresent(frame.Get("message.usage"))
		u.meterContent = frame.Get("message.content.0").Exists()
		u.incompleteMeter = true
	case "content_block_start", "content_block_delta":
		u.meterContent = true
		u.incompleteMeter = true
	case "message_delta":
		node := frame.Get("usage")
		u.meterInput = u.meterInput || anthropicInputPresent(node)
		out := node.Get("output_tokens")
		u.incompleteMeter = !u.meterInput || !meterCount(out) || (out.Int() == 0 && u.meterContent)
	}
}

// A final correction may contain only cache or thought counts. Validate
// against the accumulated raw counters, including explicit zeroes.
func (c *geminiUsageCounters) meterIncomplete(data []byte, node, cached, thoughts, image gjson.Result) bool {
	for _, field := range []gjson.Result{cached, thoughts, image} {
		if field.Type != gjson.Null && !meterCount(field) {
			c.invalidOptional = true
		}
	}
	total := geminiUsageField(node, "totalTokenCount", "total_token_count")
	if total.Type != gjson.Null {
		c.invalidTotal = !meterCount(total) || total.Int() != int64(c.prompt)+int64(c.candidates)+int64(c.thoughts)
	}
	blocked := gjson.GetBytes(data, "promptFeedback.blockReason").String() != ""
	return !c.promptValid || (!c.candidatesValid && !blocked) || c.invalidOptional || c.invalidTotal ||
		c.cached > c.prompt || c.images > c.candidates ||
		(c.candidates == 0 && len(gjson.GetBytes(data, "candidates.#.content.parts.0").Array()) > 0)
}

// Read the original metadata before the compatibility renderer fills in
// omitted counters with zero or synthesizes a terminal event.
func (u *ClaudeUsage) observeGeminiLine(line string) {
	raw, ok := strings.CutPrefix(strings.TrimSpace(line), "data:")
	raw = strings.TrimSpace(raw)
	if !ok || raw == "" || raw == "[DONE]" {
		return
	}
	if wrapped := gjson.Get(raw, "response"); wrapped.IsObject() {
		raw = wrapped.Raw
	}
	u.observeGeminiMeter([]byte(raw))
}

// Gemini reports cumulative usage. A content frame without fresh counters
// invalidates the previous snapshot until a terminal meter arrives.
func (u *ClaudeUsage) observeGeminiMeter(data []byte) {
	var counters geminiUsageCounters
	u.observeGeminiFrame(&counters, data)
}

func (u *ClaudeUsage) observeGeminiFrame(counters *geminiUsageCounters, data []byte) {
	hasOutput := gjson.GetBytes(data, "candidates.0.content.parts.0").Exists()
	finished := u.meterFinished || gjson.GetBytes(data, "candidates.0.finishReason").String() != "" ||
		gjson.GetBytes(data, "promptFeedback.blockReason").String() != ""
	visible := u.meterContent || hasOutput
	// New output invalidates prior candidate counts until refreshed.
	if hasOutput {
		counters.candidatesValid = false
	}
	if next := counters.observe(data); next != nil {
		*u = *next
		u.incompleteMeter = u.incompleteMeter || !finished || (visible && u.OutputTokens == 0)
	} else if hasOutput || (!u.meterFinished && finished) {
		u.incompleteMeter = true
	}
	u.meterContent, u.meterFinished = visible, finished
}
