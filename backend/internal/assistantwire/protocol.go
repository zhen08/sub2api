// Package assistantwire implements the opt-in single-dispatch assistant protocol.
// It is deliberately independent of model scheduling and public gateway headers.
package assistantwire

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/aibudget"
	"github.com/google/uuid"
)

const SparkModel = "qwen4-35b-a3b-nvfp4"
const Prefix = "/internal/assistant/v1"
const ChatPath = Prefix + "/chat/completions"
const MaxBody = 4 << 20

type Route struct {
	Free      bool   `json:"free,omitempty"`
	KeyID     int64  `json:"key_id"`
	GroupID   int64  `json:"group_id"`
	AccountID int64  `json:"account_id"`
	Platform  string `json:"platform"`
	URL       string `json:"url"`
}
type Gate struct {
	issuer *ecdsa.PublicKey
	scope  string
	routes map[string]Route
	secret []byte
}

var identifier = regexp.MustCompile("^[A-Za-z0-9_./:+-]{1,160}$")
var digest = regexp.MustCompile("^[a-f0-9]{64}$")
var tokenFormat = regexp.MustCompile("^[!-~]{32,256}$")
var ErrDenied = errors.New("assistant request denied")
var ErrConflict = errors.New("assistant request conflict")

// Load is called at route registration. Empty or invalid configuration never
// enables the new endpoint. The service token itself is not stored here.
func Load() (*Gate, error) {
	if os.Getenv("YMS_ASSISTANT_ENABLED") != "true" {
		return nil, nil
	}
	hash := os.Getenv("YMS_ASSISTANT_SERVICE_SHA256")
	if !digest.MatchString(hash) {
		return nil, ErrDenied
	}
	secret, _ := hex.DecodeString(hash)
	g := &Gate{secret: secret}
	if err := g.loadIssuer(); err != nil {
		return nil, err
	}
	raw := []byte(os.Getenv("YMS_ASSISTANT_ROUTES"))
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if !uniqueJSON(raw) || d.Decode(&g.routes) != nil || len(g.routes) == 0 {
		return nil, ErrDenied
	}
	keys := map[int64]bool{}
	for m, r := range g.routes {
		u, err := url.Parse(r.URL)
		if !identifier.MatchString(m) || (g.issuer == nil && (keys[r.KeyID] || r.KeyID < 1)) || (g.issuer != nil && r.KeyID != 0) || r.GroupID < 1 || r.AccountID < 1 ||
			(r.Platform != "kimi" && r.Platform != "deepseek" && r.Platform != "openai") ||
			err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" ||
			u.RawPath != "" || !strings.HasSuffix(u.Path, "/chat/completions") {
			return nil, ErrDenied
		}
		if m == SparkModel && !r.Free {
			return nil, ErrDenied
		}
		if r.Free {
			if m != SparkModel || r.Platform != "openai" {
				return nil, ErrDenied
			}
			for other, peer := range g.routes {
				if other != m && (peer.GroupID == r.GroupID || peer.AccountID == r.AccountID) {
					return nil, ErrDenied
				}
			}
		}
		keys[r.KeyID] = true
	}
	return g, nil
}

type Receipt struct {
	SendID     string `json:"send_id"`
	GatewayID  string `json:"gateway_id"`
	Digest     string `json:"request_digest"`
	Model      string `json:"model"`
	Epoch      string `json:"epoch"`
	Phase      string `json:"phase"`
	Reason     string `json:"reason"`
	AttemptID  string `json:"attempt_id"`
	Status     int    `json:"status"`
	Prompt     int    `json:"prompt_tokens"`
	Completion int    `json:"completion_tokens"`
	Total      int    `json:"total_tokens"`
}
type Call struct {
	Employee int64
	Receipt
	Route                            Route
	UID                              int64
	DB                               *sql.DB
	Ticket                           *aibudget.Ticket
	Deadline                         time.Time
	LocalReason                      string
	control                          bool
	checkedAt, observedAt, expiresAt time.Time
}

type callKey struct{}

func From(ctx context.Context) *Call {
	if ctx == nil {
		return nil
	}
	c, _ := ctx.Value(callKey{}).(*Call)
	return c
}
func Control(ctx context.Context) bool {
	c := From(ctx)
	return c != nil && c.control
}
func canonicalUUID(s string) bool {
	id, err := uuid.Parse(s)
	return err == nil && id.Version() == 4 && id.Variant() == uuid.RFC4122 && id.String() == s
}
func (g *Gate) Authenticate(r *http.Request, sendPath string) (context.Context, error) {
	one := func(name string) string {
		a := r.Header.Values(name)
		if len(a) != 1 {
			return ""
		}
		return a[0]
	}
	secret := one("X-Assistant-Service")
	r.Header.Del("X-Assistant-Service")
	sum := sha256.Sum256([]byte(secret))
	auth := one("Authorization")
	if r.TLS == nil || !r.TLS.HandshakeComplete || r.URL.RawQuery != "" || r.URL.ForceQuery ||
		!tokenFormat.MatchString(secret) || subtle.ConstantTimeCompare(sum[:], g.secret) != 1 ||
		!strings.HasPrefix(auth, "Bearer ") || len(auth) <= 7 || strings.ContainsAny(auth[7:], " \t\r\n,") ||
		len(r.Header.Values("X-Api-Key"))+len(r.Header.Values("Api-Key"))+len(r.Header.Values("X-Goog-Api-Key")) != 0 {
		return nil, ErrDenied
	}
	c := &Call{Receipt: Receipt{SendID: one("X-Assistant-Send-ID"), Digest: one("X-Assistant-Request-Digest"),
		Model: one("X-Assistant-Model"), Epoch: one("X-Assistant-Epoch")}}
	route, ok := g.routes[c.Model]
	if !ok || !canonicalUUID(c.SendID) || !identifier.MatchString(c.Epoch) || !digest.MatchString(c.Digest) {
		return nil, ErrDenied
	}
	c.Route = route
	if g.issuer != nil {
		if err := g.verifyEmployee(c, strings.TrimPrefix(auth, "Bearer "), one("X-Assistant-Deadline")); err != nil {
			return nil, err
		}
		r.Header.Del("Authorization")
	}
	if sendPath != "" {
		if sendPath != c.SendID {
			return nil, ErrDenied
		}
		c.control = true
	} else {
		raw := one("X-Assistant-Deadline")
		t, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil || !strings.HasSuffix(raw, "Z") || time.Until(t) <= 8*time.Second {
			return nil, ErrDenied
		}
		c.Deadline = t
	}
	return context.WithValue(r.Context(), callKey{}, c), nil
}

// Reject duplicate names, including escaped equivalents. The gateway and a
// provider can otherwise disagree on the model, stream mode or usage.
func uniqueJSON(b []byte) bool {
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	var value func(int) bool
	value = func(depth int) bool {
		if depth > 100 {
			return false
		}
		t, err := d.Token()
		if err != nil {
			return false
		}
		delim, ok := t.(json.Delim)
		if !ok {
			return true
		}
		keys := map[string]bool{}
		for d.More() {
			if delim == '{' {
				v, err := d.Token()
				key, ok := v.(string)
				lower := strings.ToLower(key)
				if err != nil || !ok || keys[lower] {
					return false
				}
				keys[lower] = true
			}
			if !value(depth + 1) {
				return false
			}
		}
		_, err = d.Token()
		return err == nil
	}
	if !value(0) {
		return false
	}
	_, err := d.Token()
	return err == io.EOF
}
func (c *Call) BodyOK(b []byte) bool {
	sum := sha256.Sum256(b)
	if len(b) > MaxBody || hex.EncodeToString(sum[:]) != c.Digest || !uniqueJSON(b) {
		return false
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(b, &fields) != nil {
		return false
	}
	var m string
	var max int
	return json.Unmarshal(fields["model"], &m) == nil && m == c.Model &&
		(fields["stream"] == nil || string(fields["stream"]) == "false") &&
		(fields["n"] == nil || string(fields["n"]) == "1") && fields["input"] == nil &&
		fields["max_completion_tokens"] == nil && fields["max_output_tokens"] == nil &&
		json.Unmarshal(fields["max_tokens"], &max) == nil && max >= 1 && max <= 65536 &&
		len(fields["messages"]) > 2 && fields["messages"][0] == '['
}

// A dedicated key must remain private even during maintenance or a bad TLS
// rollout. Route configuration alone must never repurpose an existing key.
const KeyTag = "purpose:hermes-assistant-v1"

func AllowsKey(ctx context.Context, id int64, tags []string) bool {
	dedicated := slices.Contains(tags, KeyTag)
	if c := From(ctx); c != nil {
		return dedicated && c.Route.KeyID == id
	}
	return !dedicated
}
