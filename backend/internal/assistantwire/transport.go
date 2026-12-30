package assistantwire

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"
)

var errUpstream = errors.New("assistant upstream outcome unknown")

// Send is only called from the native raw Chat Completions path after
// authentication, quota enforcement, account selection and URL validation.
// No proxy, SDK, plugin, forwarded headers, redirects, connection reuse, H2
// stream retry or replayable request body. A transport error is ambiguous.
func (c *Call) Send(ctx context.Context, target string, body []byte, token string) (*http.Response, error) {
	if target != c.Route.URL || !c.BodyOK(body) || token == "" {
		return nil, ErrDenied
	}
	ctx, cancel := context.WithDeadline(ctx, c.Deadline)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body))
	if err != nil || req.URL.Scheme != "https" {
		return nil, ErrDenied
	}
	req.GetBody = nil
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	tr := &http.Transport{Protocols: protocols, DisableKeepAlives: true, DisableCompression: true,
		TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12}, TLSHandshakeTimeout: 8 * time.Second,
		MaxResponseHeaderBytes: 64 << 10}
	defer tr.CloseIdleConnections()
	if err = c.arm(ctx); err != nil {
		return nil, ErrDenied
	}
	if ctx.Err() != nil || time.Until(c.Deadline) <= 8*time.Second || !c.Ready() {
		return nil, errUpstream
	}
	if c.Route.Platform == "kimi" {
		req.Header.Set("X-Msh-Client-Request-Id", c.AttemptID)
	}
	resp, err := tr.RoundTrip(req)
	if err != nil {
		return nil, errUpstream
	}
	// Close the original body even after replacing it with a replayable reader.
	defer func(body io.ReadCloser) { _ = body.Close() }(resp.Body)
	c.Status = resp.StatusCode
	b, err := io.ReadAll(io.LimitReader(resp.Body, MaxBody+1))
	if err != nil || len(b) > MaxBody || resp.StatusCode != http.StatusOK || !c.parseMeter(b) {
		return nil, errUpstream
	}
	// Preserve evidence and run native charging even if the caller disconnected.
	save, stop := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer stop()
	if err = c.recordMeter(save); err != nil {
		return nil, errUpstream
	}
	resp.Body = io.NopCloser(bytes.NewReader(b))
	return resp, nil
}

func (c *Call) parseMeter(b []byte) bool {
	var root map[string]json.RawMessage
	if !uniqueJSON(b) || json.Unmarshal(b, &root) != nil || root["error"] != nil {
		return false
	}
	var model string
	var usage map[string]json.RawMessage
	var input, output, total int
	if json.Unmarshal(root["model"], &model) != nil || model != c.Model ||
		json.Unmarshal(root["usage"], &usage) != nil || json.Unmarshal(usage["prompt_tokens"], &input) != nil ||
		json.Unmarshal(usage["completion_tokens"], &output) != nil || json.Unmarshal(usage["total_tokens"], &total) != nil ||
		input < 1 || output < 1 || input > 1<<30 || output > 1<<30 || input+output != total {
		return false
	}
	c.Prompt, c.Completion, c.Total = input, output, total
	return true
}
