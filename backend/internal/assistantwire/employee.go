package assistantwire

import (
	"context"
	"crypto/ecdsa"
	"crypto/sha256"
	"crypto/x509"
	"database/sql"
	"encoding/base64"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

// A dedicated listener pins the issuer public key and approved projection.
// A relay has no signing capability and never receives an employee API key.
func (g *Gate) loadIssuer() error {
	raw := os.Getenv("YMS_ASSISTANT_ISSUER_SPKI")
	g.scope = os.Getenv("YMS_ASSISTANT_ROUTE_SHA256")
	if raw == "" && g.scope == "" {
		return nil
	}
	der, err := base64.StdEncoding.DecodeString(raw)
	if err != nil || !digest.MatchString(g.scope) {
		return ErrDenied
	}
	pub, err := x509.ParsePKIXPublicKey(der)
	if err != nil {
		return ErrDenied
	}
	key, ok := pub.(*ecdsa.PublicKey)
	if !ok || key.Curve.Params().BitSize < 256 {
		return ErrDenied
	}
	g.issuer = key
	return nil
}

func (g *Gate) verifyEmployee(c *Call, token, deadline string) error {
	id, encoded, ok := strings.Cut(token, ".")
	uid, err := strconv.ParseInt(id, 10, 64)
	if !ok || err != nil || uid <= 0 || strconv.FormatInt(uid, 10) != id {
		return ErrDenied
	}
	expiry, err := time.Parse(time.RFC3339Nano, deadline)
	remaining := time.Until(expiry)
	if err != nil || expiry.UTC().Format(time.RFC3339Nano) != deadline || remaining > 185*time.Second || remaining < -30*time.Second {
		return ErrDenied
	}
	sig, err := base64.RawURLEncoding.Strict().DecodeString(encoded)
	if err != nil {
		return ErrDenied
	}
	material := strings.Join([]string{"yunmostar/assistant/send/v1", id, g.scope, c.SendID, c.Epoch, c.Model, c.Digest, deadline}, "\n")
	hash := sha256.Sum256([]byte(material))
	if !ecdsa.VerifyASN1(g.issuer, hash[:], sig) {
		return ErrDenied
	}
	c.Employee = uid
	return nil
}

// Resolve only an explicitly provisioned internal binding. Never fall back to
// personal client keys or a default service account. Reject duplicate matches.
func (c *Call) BindEmployee(ctx context.Context, db *sql.DB, r *http.Request) error {
	if c.Employee == 0 {
		return nil
	}
	if db == nil {
		return ErrDenied
	}
	var key string
	err := db.QueryRowContext(ctx, `SELECT min(k.id),min(k.key) FROM api_keys k
 JOIN users u ON u.id=k.user_id JOIN groups g ON k.group_id=g.id
 WHERE u.source='yunmostar' AND u.source_id=$1 AND u.deleted_at IS NULL AND u.status='active'
 AND k.group_id=$2 AND k.source='ymp-assistant' AND k.deleted_at IS NULL
 AND k.tags @> '["purpose:hermes-assistant-v1"]'::jsonb
 AND k.status='active' AND (k.expires_at IS NULL OR k.expires_at>now())
 AND g.deleted_at IS NULL AND g.status='active' AND g.platform=$3
 HAVING count(*)=1`, strconv.FormatInt(c.Employee, 10), c.Route.GroupID, c.Route.Platform).Scan(&c.Route.KeyID, &key)
	if err != nil || key == "" || c.Route.KeyID <= 0 {
		return ErrDenied
	}
	r.Header.Set("Authorization", "Bearer "+key)
	return nil
}
