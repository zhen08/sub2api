package assistantwire

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestAssistantReadiness(t *testing.T) {
	path := t.TempDir() + "/status"
	t.Setenv("YMS_ASSISTANT_QWEN_READY_FILE", path)
	c := Call{Receipt: Receipt{Model: "qwen4-35b-a3b-nvfp4"}, Route: Route{Free: true, KeyID: 1, GroupID: 2, AccountID: 3, Platform: "openai", URL: "https://spark.invalid/v1/chat/completions"}}
	require.False(t, c.Ready())
	now := time.Now().UTC()
	first := readiness{Route: c.Route, Model: c.Model, Ready: true, Observed: now.Format(time.RFC3339Nano), Expires: now.Add(time.Minute).Format(time.RFC3339Nano)}
	write := func(v readiness) {
		raw, err := json.Marshal(v)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(path, raw, 0600))
	}
	write(first)
	require.False(t, c.readyAt(filepath.Dir(path)+"/./"+filepath.Base(path), now))
	require.True(t, c.readyAt(path, now))
	require.True(t, c.readyAt(path, now.Add(10*time.Second)))
	require.False(t, c.readyAt(path, now.Add(time.Second)), "clock moved backward")
	require.False(t, c.readyAt(path, now.Add(time.Minute)), "expired")
	require.NoError(t, os.Symlink(path, path+".link"))
	require.False(t, c.readyAt(path+".link", now.Add(15*time.Second)))
	for _, change := range []func(*readiness){
		func(v *readiness) { v.KeyID++ }, func(v *readiness) { v.GroupID++ }, func(v *readiness) { v.AccountID++ },
		func(v *readiness) { v.URL += "2" }, func(v *readiness) { v.Model += "2" }, func(v *readiness) { v.Ready = false },
		func(v *readiness) { v.Observed = now.Add(time.Minute).Format(time.RFC3339Nano) },
		func(v *readiness) { v.Expires = now.Add(61 * time.Second).Format(time.RFC3339Nano) },
		func(v *readiness) {
			v.Observed = now.Add(-time.Second).Format(time.RFC3339Nano)
			v.Expires = now.Add(45 * time.Second).Format(time.RFC3339Nano)
		},
	} {
		bad := first
		change(&bad)
		write(bad)
		require.False(t, c.readyAt(path, now.Add(15*time.Second)))
	}
	write(first)
	require.NoError(t, os.Chmod(path, 0666))
	require.False(t, c.readyAt(path, now.Add(15*time.Second)))
	c.Model = "kimi-k3.1-pro"
	require.True(t, c.Ready())
}

func TestAssistantFreeScope(t *testing.T) {
	t.Setenv("YMS_ASSISTANT_ENABLED", "true")
	t.Setenv("YMS_ASSISTANT_SERVICE_SHA256", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	free := Route{Free: true, KeyID: 1, GroupID: 2, AccountID: 3, Platform: "openai", URL: "https://spark.invalid/v1/chat/completions"}
	load := func(routes map[string]Route) error {
		raw, err := json.Marshal(routes)
		require.NoError(t, err)
		t.Setenv("YMS_ASSISTANT_ROUTES", string(raw))
		_, err = Load()
		return err
	}
	require.NoError(t, load(map[string]Route{SparkModel: free}))
	require.ErrorIs(t, load(map[string]Route{"other": free}), ErrDenied)
	paid := free
	paid.Free = false
	require.ErrorIs(t, load(map[string]Route{SparkModel: paid}), ErrDenied)
	wrong := free
	wrong.Platform = "kimi"
	require.ErrorIs(t, load(map[string]Route{SparkModel: wrong}), ErrDenied)
	peer := Route{KeyID: 4, GroupID: 2, AccountID: 6, Platform: "deepseek", URL: "https://provider.invalid/v1/chat/completions"}
	require.ErrorIs(t, load(map[string]Route{SparkModel: free, "peer": peer}), ErrDenied)
	peer.GroupID = 5
	peer.AccountID = free.AccountID
	require.ErrorIs(t, load(map[string]Route{SparkModel: free, "peer": peer}), ErrDenied)
}
