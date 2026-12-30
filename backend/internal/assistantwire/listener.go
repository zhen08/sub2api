package assistantwire

import (
	"context"
	"crypto/tls"
	"errors"
	"log"
	"net"
	"net/http"
	"net/netip"
	"os"
	"strings"
	"time"
)

// ListenTLS binds only an explicitly configured private IP or loopback.
// No wildcard listen, plaintext fallback or reliance on forwarded TLS headers.
func ListenTLS(next http.Handler) (func(), error) {
	addr, err := netip.ParseAddrPort(os.Getenv("YMS_ASSISTANT_TLS_ADDR"))
	if err != nil || addr.Port() == 0 || (!addr.Addr().IsPrivate() && !addr.Addr().IsLoopback()) || next == nil {
		return nil, ErrDenied
	}
	pair, err := tls.LoadX509KeyPair(os.Getenv("YMS_ASSISTANT_TLS_CERT"), os.Getenv("YMS_ASSISTANT_TLS_KEY"))
	if err != nil {
		return nil, errors.New("invalid assistant TLS certificate or key")
	}
	ln, err := net.Listen("tcp", addr.String())
	if err != nil {
		return nil, err
	}
	srv := &http.Server{Handler: privateHandler(next), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second,
		IdleTimeout: 30 * time.Second, MaxHeaderBytes: 32 << 10,
		TLSConfig: &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{pair}}}
	go func() {
		if err := srv.ServeTLS(ln, "", ""); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("Assistant TLS listener stopped: %v", err)
		}
	}()
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if srv.Shutdown(ctx) != nil {
			_ = srv.Close()
		}
	}, nil
}

func privateHandler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path
		send := strings.TrimPrefix(path, Prefix+"/sends/")
		valid := r.Method == http.MethodPost && path == ChatPath ||
			r.Method == http.MethodGet && canonicalUUID(send) ||
			r.Method == http.MethodPost && strings.HasSuffix(send, "/seal") && canonicalUUID(strings.TrimSuffix(send, "/seal"))
		if r.URL.RawPath != "" || r.URL.RawQuery != "" || r.URL.ForceQuery || !valid {
			http.NotFound(w, r)
			return
		}
		next.ServeHTTP(w, r)
	})
}
