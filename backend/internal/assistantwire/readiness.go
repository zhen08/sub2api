package assistantwire

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// A separate trusted local monitor owns and atomically publishes this file.
// The gateway never contacts a model to probe, warm it or refresh its lease.
type readiness struct {
	Route
	Model    string `json:"model"`
	Ready    bool   `json:"ready"`
	Observed string `json:"observed_at"`
	Expires  string `json:"expires_at"`
}

func (c *Call) Ready() bool {
	if !strings.HasPrefix(strings.ToLower(c.Model), "qwen") {
		return true
	}
	return c.Model == SparkModel && c.Route.Free && c.readyAt(os.Getenv("YMS_ASSISTANT_QWEN_READY_FILE"), time.Now().UTC())
}

func (c *Call) readyAt(path string, now time.Time) bool {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || now.Before(c.checkedAt) {
		return false
	}
	const max = 4096
	// Resolve both lookups under one directory handle, even if the monitor
	// atomically replaces the directory between checks.
	dir, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return false
	}
	defer func() { _ = dir.Close() }()
	name := filepath.Base(path)
	info, err := dir.Lstat(name)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0022 != 0 || info.Size() > max {
		return false
	}
	f, err := dir.Open(name)
	if err != nil {
		return false
	}
	defer func() { _ = f.Close() }()
	current, err := f.Stat()
	if err != nil || !os.SameFile(info, current) || current.Mode().Perm()&0022 != 0 {
		return false
	}
	raw, err := io.ReadAll(io.LimitReader(f, max+1))
	if err != nil || len(raw) > max || !uniqueJSON(raw) {
		return false
	}
	var v readiness
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	expected := c.Route
	if c.Employee != 0 {
		expected.KeyID = 0
	}
	if d.Decode(&v) != nil || !v.Ready || v.Route != expected || v.Model != c.Model ||
		!strings.HasSuffix(v.Observed, "Z") || !strings.HasSuffix(v.Expires, "Z") {
		return false
	}
	observed, err := time.Parse(time.RFC3339Nano, v.Observed)
	if err != nil || observed.After(now) || observed.Before(c.observedAt) {
		return false
	}
	expires, err := time.Parse(time.RFC3339Nano, v.Expires)
	if err != nil || !now.Before(expires) || expires.Sub(observed) > time.Minute {
		return false
	}
	c.observedAt, c.expiresAt, c.checkedAt = observed, expires, now
	return true
}
