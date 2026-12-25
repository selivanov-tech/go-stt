package main

import (
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestHealthcheck(t *testing.T) {
	status := http.StatusOK
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/healthz" {
			t.Errorf("path = %q", r.URL.Path)
		}
		w.WriteHeader(status)
	}))
	addr := strings.TrimPrefix(ts.URL, "http://")
	_, port, _ := net.SplitHostPort(addr)
	for _, listen := range []string{addr, ":" + port, "0.0.0.0:" + port, "[::]:" + port} {
		if err := healthcheck(listen); err != nil {
			t.Errorf("healthcheck(%q) = %v, want nil", listen, err)
		}
	}

	status = http.StatusInternalServerError
	if healthcheck(addr) == nil {
		t.Error("a 500 must be unhealthy")
	}
	ts.Close()
	if healthcheck(addr) == nil {
		t.Error("a stopped service must be unhealthy")
	}
}
