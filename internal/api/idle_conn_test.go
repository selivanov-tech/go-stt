package api_test

import (
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/selivanov-tech/go-stt/internal/config"
	"github.com/selivanov-tech/go-stt/internal/worker"
)

// oneAnswerPerConnection stands in for a worker whose limit for idle connections runs
// out just as the next request is on its way: that request finds the connection closed.
// The first answer does not announce it.
func oneAnswerPerConnection(next http.HandlerFunc) http.HandlerFunc {
	var used sync.Map
	return func(w http.ResponseWriter, r *http.Request) {
		if _, again := used.LoadOrStore(r.RemoteAddr, true); again {
			if conn, _, err := w.(http.Hijacker).Hijack(); err == nil {
				_ = conn.Close()
			}
			return
		}
		if r.URL.Path == "/health" {
			_, _ = w.Write([]byte(`{"status":"ok","catalog":[],"loaded":[]}`))
			return
		}
		next(w, r)
	}
}

// Whatever talked to the worker before, a transcription never meets a connection that
// the worker is about to close.
func TestTranscriptionAfterAnIdleConnectionWasClosed(t *testing.T) {
	for name, before := range map[string]func(t *testing.T, service, workerURL string){
		"a transcription": func(t *testing.T, service, _ string) {
			if code, _, out := post(t, service+"/v1/transcribe", validBody); code != http.StatusOK {
				t.Fatalf("the first transcription = %d %v", code, out)
			}
		},
		"the engine list": func(t *testing.T, service, _ string) {
			if code, _, out := call(t, http.MethodGet, service+"/v1/engines", ""); code != http.StatusOK {
				t.Fatalf("engines = %d %v", code, out)
			}
		},
		"the health check of the supervisor": func(t *testing.T, _, workerURL string) {
			if err := worker.WaitHealthy(workerURL, patience); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run("after "+name, func(t *testing.T) {
			workerURL := serve(t, oneAnswerPerConnection(recognize(rawText)))
			b := backendOf(t, "memory", "")
			s := startOn(t, config.Config{QueueWorkers: 1}, b, workerURL, workerURL)
			before(t, s.URL, workerURL)
			time.Sleep(10 * time.Millisecond) // idle for a moment; the outcome does not depend on it
			if code, _, out := post(t, s.URL+"/v1/transcribe", validBody); code != http.StatusOK || out["text"] != rawText {
				t.Fatalf("the next transcription = %d %v, want 200", code, out)
			}
		})
	}
}
