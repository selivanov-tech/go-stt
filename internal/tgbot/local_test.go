package tgbot

import (
	"context"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"
)

// The token is in the path of every request, so nothing may be sent before the check.
func TestLocalServerMustHaveAPrivateAddress(t *testing.T) {
	for address, allowed := range map[string]bool{
		"127.0.0.1:1":              true,
		"[::1]:1":                  true,
		"10.255.255.254:1":         true,
		"172.18.0.5:1":             true,
		"192.168.1.1:1":            true,
		"[fd00::1]:1":              true,
		"[::ffff:127.0.0.1]:1":     true,
		"149.154.167.220:80":       false,
		"172.32.0.1:80":            false,
		"169.254.169.254:80":       false,
		"0.0.0.0:80":               false,
		"[2001:67c:4e8:f004::9]:1": false,
		"[::ffff:8.8.8.8]:80":      false,
	} {
		t.Run(address, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			defer cancel()
			_, err := newLocalHTTPClient().Transport.(*http.Transport).DialContext(ctx, "tcp", address)
			refused := err != nil && transportError("x", err).kind == kindAddress
			if refused == allowed {
				t.Fatalf("err = %v, want allowed = %v", err, allowed)
			}
		})
	}
}

func TestPublicAddressOfTheLocalServerEndsTheBot(t *testing.T) {
	log := &syncBuffer{}
	cfg := Config{Token: NewSecret(testToken), LocalAPIURL: "http://8.8.8.8:1", LocalAPIDir: t.TempDir(), Workers: 1}
	err := New(cfg, slog.New(slog.NewTextHandler(log, nil))).Run(t.Context())
	if err == nil || !strings.Contains(err.Error(), "public address refused") {
		t.Fatalf("err = %v", err)
	}
	if s := err.Error() + log.String(); strings.Contains(s, testToken) || strings.Contains(s, "8.8.8.8") {
		t.Fatalf("the token or the address is in the output: %s", s)
	}
}

func TestLocalClientIgnoresTheProxy(t *testing.T) {
	if newLocalHTTPClient().Transport.(*http.Transport).Proxy != nil {
		t.Fatal("requests to the local server may go through a proxy")
	}
}
