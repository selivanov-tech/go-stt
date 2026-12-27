package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/selivanov-tech/go-stt/internal/api"
	"github.com/selivanov-tech/go-stt/internal/config"
	"github.com/selivanov-tech/go-stt/internal/queue"
	"github.com/selivanov-tech/go-stt/internal/store"
)

const (
	rawText   = "raw words from the recognizer"
	fixedText = "Raw words from the recognizer."
	audioB64  = "c2VjcmV0LWF1ZGlv"
	apiKey    = "test-key-0123456789"
)

var routes = []string{"/v1/transcribe", "/v1/jobs"}

func startServer(t *testing.T, cfg config.Config, worker, llm http.HandlerFunc) *httptest.Server {
	t.Helper()
	w := httptest.NewServer(worker)
	l := httptest.NewServer(llm)
	cfg.Profile, cfg.DefaultEngine = config.ProfileLocal, "python:mock"
	cfg.WorkerURL, cfg.CorrectBaseURL, cfg.CorrectModel = w.URL, l.URL, "test/model"
	q := queue.NewInProc(cfg.MaxInFlight(), cfg.MaxInFlight())
	ts := httptest.NewServer(api.NewServer(cfg, q, store.NewMemory()).Routes())
	t.Cleanup(func() {
		ts.Close()
		_ = q.Shutdown(context.Background())
		l.Close()
		w.Close()
	})
	return ts
}

func recognize(text string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body) // an answer before the end of a long body can break the connection
		_ = json.NewEncoder(w).Encode(map[string]any{"text": text, "engine": "mock", "latency_ms": 1})
	}
}

func llmAnswer(text string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []any{map[string]any{"message": map[string]any{"content": text}, "finish_reason": "stop"}},
			"usage":   map[string]any{"cost": 0.00002},
		})
	}
}

func post(t *testing.T, url, body string) (int, http.Header, map[string]any) {
	t.Helper()
	resp, err := http.Post(url, "application/json", strings.NewReader(body))
	if err != nil {
		t.Errorf("post: %v", err)
		return 0, nil, nil
	}
	defer func() { _ = resp.Body.Close() }()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	_, _ = io.Copy(io.Discard, resp.Body) // or the connection is not used again
	return resp.StatusCode, resp.Header, out
}

// patience is how long a test waits for an event. It only bounds a hang, so it is far
// above what a slow machine needs.
const patience = time.Minute

func waitJob(t *testing.T, base string, id any) map[string]any {
	t.Helper()
	for deadline := time.Now().Add(patience); time.Now().Before(deadline); time.Sleep(2 * time.Millisecond) {
		resp, err := http.Get(base + "/v1/jobs/" + id.(string))
		if err != nil {
			t.Fatal(err)
		}
		var out map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&out)
		_, _ = io.Copy(io.Discard, resp.Body) // or the connection is not used again
		_ = resp.Body.Close()
		if out["status"] == "done" || out["status"] == "failed" {
			return out
		}
	}
	t.Fatalf("the job did not finish in %v", patience)
	return nil
}

// result sends a request to either route and returns the finished answer.
func result(t *testing.T, base, route, body string) map[string]any {
	t.Helper()
	code, _, out := post(t, base+route, body)
	if route == "/v1/jobs" && code == http.StatusAccepted {
		return waitJob(t, base, out["job_id"])
	}
	if code != http.StatusOK {
		t.Fatalf("%s = %d %v", route, code, out)
	}
	return out
}

func TestCorrection(t *testing.T) {
	fail := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusBadGateway) }
	hang := func(_ http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		<-r.Context().Done()
	}
	cases := []struct {
		name, key, text string
		llm             http.HandlerFunc
		status          string
	}{
		{"done", apiKey, rawText, llmAnswer(fixedText), "done"},
		{"http error", apiKey, rawText, fail, "failed"},
		{"timeout", apiKey, rawText, hang, "failed"},
		{"rejected answer", apiKey, rawText, llmAnswer(strings.Repeat(fixedText, 5)), "failed"},
		{"no key", "", rawText, llmAnswer(fixedText), "unavailable"},
		{"empty text", apiKey, "", llmAnswer(fixedText), "skipped"},
	}
	for _, tc := range cases {
		for _, route := range routes {
			t.Run(tc.name+route, func(t *testing.T) {
				cfg := config.Config{QueueWorkers: 1, CorrectAPIKey: tc.key, CorrectTimeout: patience}
				if tc.name == "timeout" {
					cfg.CorrectTimeout = 200 * time.Millisecond
				}
				ts := startServer(t, cfg, recognize(tc.text), tc.llm)
				out := result(t, ts.URL, route, `{"audio_base64":"`+audioB64+`","correct":true}`)

				if text, _ := out["text"].(string); text != tc.text {
					t.Errorf("text = %q, want the raw %q", text, tc.text)
				}
				info, _ := out["correction"].(map[string]any)
				if info["status"] != tc.status {
					t.Fatalf("correction = %v, want status %q", info, tc.status)
				}
				corrected, present := out["corrected_text"]
				if tc.status != "done" {
					if present {
						t.Errorf("corrected_text = %v, want it absent", corrected)
					}
					return
				}
				if corrected != fixedText || info["model"] != "test/model" || info["cost_usd"] != 0.00002 || info["latency_ms"] == nil {
					t.Errorf("corrected_text = %v, correction = %v", corrected, info)
				}
			})
		}
	}
}

func TestNoNewFieldsWithoutTheFlag(t *testing.T) {
	ts := startServer(t, config.Config{QueueWorkers: 1, CorrectAPIKey: apiKey}, recognize(rawText),
		func(http.ResponseWriter, *http.Request) { t.Error("the LLM was called") })
	for _, route := range routes {
		out := result(t, ts.URL, route, `{"audio_base64":"`+audioB64+`"}`)
		_, corrected := out["corrected_text"]
		_, correction := out["correction"]
		if corrected || correction || out["text"] != rawText {
			t.Errorf("%s = %v, want the old answer", route, out)
		}
	}
}

func TestLimitIsSharedAndRefusesAtOnce(t *testing.T) {
	atWorker, release := make(chan struct{}, 10), make(chan struct{})
	worker := func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		atWorker <- struct{}{}
		<-release
		recognize(rawText)(w, r)
	}
	ts := startServer(t, config.Config{QueueWorkers: 2, QueueBuffer: 1}, worker, llmAnswer(fixedText))
	body := `{"audio_base64":"` + audioB64 + `"}`

	syncCode := make(chan int, 1)
	go func() {
		code, _, _ := post(t, ts.URL+"/v1/transcribe", body)
		syncCode <- code
	}()
	<-atWorker
	_, _, first := post(t, ts.URL+"/v1/jobs", body)
	<-atWorker

	code, _, waiting := post(t, ts.URL+"/v1/jobs", body)
	if code != http.StatusAccepted {
		t.Fatalf("third request = %d, want 202", code)
	}
	select {
	case <-atWorker:
		t.Fatal("the third request ran while two were running")
	case <-time.After(100 * time.Millisecond):
	}

	big := `{"audio_base64":"` + strings.Repeat("A", 24<<20) + `"}`
	for _, route := range routes {
		for name, b := range map[string]string{"small": body, "24 MiB": big} {
			started := time.Now()
			code, header, _ := post(t, ts.URL+route, b)
			if code != http.StatusTooManyRequests || header.Get("Retry-After") == "" {
				t.Errorf("%s %s beyond the bound = %d, Retry-After %q", name, route, code, header.Get("Retry-After"))
			}
			if d := time.Since(started); d > 2*time.Second {
				t.Errorf("%s %s was refused after %v, want at once", name, route, d)
			}
		}
	}

	close(release)
	if code := <-syncCode; code != http.StatusOK {
		t.Errorf("sync request = %d, want 200", code)
	}
	for _, j := range []map[string]any{first, waiting} {
		if out := waitJob(t, ts.URL, j["job_id"]); out["status"] != "done" {
			t.Errorf("job = %v, want done", out)
		}
	}
}

func TestCorrectionFreesTheSlot(t *testing.T) {
	atLLM, release := make(chan struct{}, 2), make(chan struct{})
	llm := func(w http.ResponseWriter, r *http.Request) {
		atLLM <- struct{}{}
		<-release
		llmAnswer(fixedText)(w, r)
	}
	cfg := config.Config{QueueWorkers: 1, QueueBuffer: 1, CorrectAPIKey: apiKey}
	ts := startServer(t, cfg, recognize(rawText), llm)
	body := `{"audio_base64":"` + audioB64 + `","correct":true}`
	_, _, job := post(t, ts.URL+"/v1/jobs", body)
	<-atLLM

	_, _, second := post(t, ts.URL+"/v1/jobs", body)
	select {
	case <-atLLM: // the second one was recognized while the first is being corrected
	case <-time.After(2 * time.Second):
		t.Error("the correction holds the transcription slot")
	}
	if code, _, _ := post(t, ts.URL+"/v1/jobs", body); code != http.StatusTooManyRequests {
		t.Errorf("a third request = %d, want 429: corrections keep their places", code)
	}
	close(release)
	waitJob(t, ts.URL, job["job_id"])
	waitJob(t, ts.URL, second["job_id"])
}

func TestPlaceIsFreedAfterEveryOutcome(t *testing.T) {
	var hang atomic.Bool
	worker := func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if hang.Load() {
			<-r.Context().Done()
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
	}
	ts := startServer(t, config.Config{QueueWorkers: 1}, worker, llmAnswer(fixedText))
	body := `{"audio_base64":"` + audioB64 + `"}`
	// The place is given back just after the answer is written, so allow a moment.
	expect := func(route, body string, want int) map[string]any {
		t.Helper()
		var code int
		var out map[string]any
		for range 200 {
			if code, _, out = post(t, ts.URL+route, body); code != http.StatusTooManyRequests {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		if code != want {
			t.Fatalf("%s = %d, want %d", route, code, want)
		}
		return out
	}

	expect("/v1/transcribe", "{", http.StatusBadRequest)
	expect("/v1/jobs", `{"language":"ru"}`, http.StatusBadRequest)
	expect("/v1/transcribe", body, http.StatusBadGateway)
	waitJob(t, ts.URL, expect("/v1/jobs", body, http.StatusAccepted)["job_id"])

	hang.Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+"/v1/transcribe", strings.NewReader(body))
	if resp, err := http.DefaultClient.Do(req); err == nil {
		_ = resp.Body.Close()
		t.Fatal("the client was expected to give up")
	}
	hang.Store(false)
	expect("/v1/transcribe", body, http.StatusBadGateway)
}

func TestWorkerCodes(t *testing.T) {
	for code, want := range map[int]int{
		http.StatusBadRequest:            http.StatusBadRequest,
		http.StatusRequestEntityTooLarge: http.StatusRequestEntityTooLarge,
		http.StatusInternalServerError:   http.StatusBadGateway,
		http.StatusNotFound:              http.StatusBadGateway,
	} {
		ts := startServer(t, config.Config{QueueWorkers: 1}, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(code)
			_, _ = io.WriteString(w, `{"detail":"audio is too long"}`)
		}, llmAnswer(fixedText))
		body := `{"audio_base64":"` + audioB64 + `","correct":true}`

		if got, _, _ := post(t, ts.URL+"/v1/transcribe", body); got != want {
			t.Errorf("worker %d: sync = %d, want %d", code, got, want)
		}
		_, _, submitted := post(t, ts.URL+"/v1/jobs", body)
		if submitted["job_id"] == nil {
			t.Fatalf("worker %d: job was not accepted: %v", code, submitted)
		}
		out := waitJob(t, ts.URL, submitted["job_id"])
		msg, _ := out["error"].(string)
		if out["status"] != "failed" || !strings.Contains(msg, fmt.Sprintf("worker returned %d", code)) {
			t.Errorf("worker %d: job = %v, want the code in the error", code, out)
		}
	}
}

func TestLogsHoldNoTextAudioOrKey(t *testing.T) {
	var mu sync.Mutex
	var logs bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(writerFunc(func(p []byte) (int, error) {
		mu.Lock()
		defer mu.Unlock()
		return logs.Write(p)
	}), &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer slog.SetDefault(old)

	// Both upstreams repeat what they were sent, as real ones do in their errors.
	echo := func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write(append(b, r.Header.Get("Authorization")...))
	}
	cfg := config.Config{QueueWorkers: 1, QueueBuffer: 4, CorrectAPIKey: apiKey}
	body := `{"audio_base64":"` + audioB64 + `","correct":true}`
	for _, route := range routes {
		result(t, startServer(t, cfg, recognize(rawText), llmAnswer(fixedText)).URL, route, body)
		result(t, startServer(t, cfg, recognize(rawText), echo).URL, route, body)
	}
	broken := startServer(t, cfg, echo, llmAnswer(fixedText))
	post(t, broken.URL+"/v1/transcribe", body)
	_, _, submitted := post(t, broken.URL+"/v1/jobs", body)
	waitJob(t, broken.URL, submitted["job_id"])

	mu.Lock()
	defer mu.Unlock()
	got := logs.String()
	t.Logf("log:\n%s", got)
	for _, want := range []string{"correction=done", "correction=failed", "correction_reason=http_400", "reason=worker_400", "chars=29"} {
		if !strings.Contains(got, want) {
			t.Errorf("the log has no %q", want)
		}
	}
	for name, secret := range map[string]string{"raw text": "recognizer", "corrected text": "Raw", "audio": audioB64, "key": apiKey} {
		if strings.Contains(got, secret) {
			t.Errorf("the log holds the %s", name)
		}
	}
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

func TestVersion(t *testing.T) {
	ts := startServer(t, config.Config{QueueWorkers: 1}, recognize(rawText), llmAnswer(fixedText))
	resp, err := http.Get(ts.URL + "/version")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var out map[string]string
	_ = json.NewDecoder(resp.Body).Decode(&out)
	_, _ = io.Copy(io.Discard, resp.Body) // or the connection is not used again
	if resp.StatusCode != http.StatusOK || out["commit"] != "dev" || out["build_time"] != "unknown" {
		t.Fatalf("version = %d %v", resp.StatusCode, out)
	}
}
