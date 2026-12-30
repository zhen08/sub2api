package assistantwire

import (
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestAssistantGate(t *testing.T) {
	t.Setenv("YMS_ASSISTANT_ENABLED", "false")
	gate, err := Load()
	require.NoError(t, err)
	require.Nil(t, gate)
	secret := strings.Repeat("a", 44)
	t.Setenv("YMS_ASSISTANT_ENABLED", "true")
	t.Setenv("YMS_ASSISTANT_SERVICE_SHA256", fmt.Sprintf("%x", sha256.Sum256([]byte(secret))))
	t.Setenv("YMS_ASSISTANT_ROUTES", `{"example":{"platform":"kimi","key_id":1,"account_id":2,"group_id":3,"url":"https://model.invalid/v1/chat/completions"}}`)
	gate, err = Load()
	require.NoError(t, err)
	request := func() *http.Request {
		r := httptest.NewRequest("POST", "https://gateway.invalid"+ChatPath, nil)
		r.Header.Set("X-Assistant-Service", secret)
		r.Header.Set("X-Assistant-Model", "example")
		r.Header.Set("X-Assistant-Deadline", time.Now().UTC().Add(time.Minute).Format(time.RFC3339Nano))
		r.Header.Set("X-Assistant-Request-Digest", strings.Repeat("a", 64))
		r.Header.Set("X-Assistant-Send-ID", uuid.NewString())
		r.Header.Set("X-Assistant-Epoch", "v1")
		r.Header.Set("Authorization", "Bearer synthetic")
		return r
	}
	for _, change := range []func(*http.Request){
		func(r *http.Request) { r.TLS = nil; r.Header.Set("X-Forwarded-Proto", "https") },
		func(r *http.Request) { r.Header.Add("X-Assistant-Epoch", "v2") },
		func(r *http.Request) { r.Header.Set("X-Assistant-Service", "invalid") },
		func(r *http.Request) { r.Header.Set("X-Assistant-Model", "different") },
		func(r *http.Request) { r.Header.Set("X-Api-Key", "other") },
		func(r *http.Request) {
			r.Header.Set("X-Assistant-Deadline", time.Now().UTC().Add(8*time.Second).Format(time.RFC3339Nano))
		},
	} {
		r := request()
		change(r)
		_, err = gate.Authenticate(r, "")
		require.ErrorIs(t, err, ErrDenied)
		require.Empty(t, r.Header.Get("X-Assistant-Service"))
	}
	r := request()
	require.False(t, AllowsKey(r.Context(), 1, []string{KeyTag}))
	require.True(t, AllowsKey(r.Context(), 1, nil))
	ctx, err := gate.Authenticate(r, "")
	require.NoError(t, err)
	require.True(t, AllowsKey(ctx, 1, []string{KeyTag}))
	require.False(t, AllowsKey(ctx, 2, []string{KeyTag}))
	require.False(t, AllowsKey(ctx, 1, nil))
	require.False(t, Control(ctx))
	t.Setenv("YMS_ASSISTANT_ROUTES", `{"duplicate":{},"duplicate":{}}`)
	_, err = Load()
	require.ErrorIs(t, err, ErrDenied)
}

func TestAssistantStrictPayload(t *testing.T) {
	c := &Call{Receipt: Receipt{Model: "example"}}
	for _, extra := range []string{`"stream":true`, `"m\u006fdel":"other"`, `"max_tokens":1`, `"n":2`, `"input":"x"`, `"stream":false`} {
		b := []byte(`{"model":"example","messages":[{}],"max_tokens":100,` + extra + `}`)
		c.Digest = fmt.Sprintf("%x", sha256.Sum256(b))
		require.Equal(t, extra == `"stream":false`, c.BodyOK(b))
		require.False(t, c.BodyOK(append(b, ' ')))
	}
	for _, invalid := range []string{`{}`, `{"prompt_tokens":2,"completion_tokens":1,"total_tokens":4}`, `{"prompt_tokens":2,"completion_tokens":1,"total_tokens":3,"total_tokens":3}`} {
		require.False(t, c.parseMeter([]byte(`{"model":"example","usage":`+invalid+`}`)))
	}
}
