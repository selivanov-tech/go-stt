package api_test

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/selivanov-tech/go-stt/internal/config"
	"github.com/selivanov-tech/go-stt/internal/job"
	"github.com/selivanov-tech/go-stt/internal/store"
)

type answer struct {
	code   int
	header http.Header
	body   map[string]any
}

func inBackground(t *testing.T, url, body string) <-chan answer {
	out := make(chan answer, 1)
	go func() {
		code, header, body := post(t, url, body)
		out <- answer{code, header, body}
	}()
	return out
}

func getJob(t *testing.T, base string, id any) map[string]any {
	t.Helper()
	code, _, out := call(t, http.MethodGet, base+"/v1/jobs/"+id.(string), "")
	if code != http.StatusOK {
		t.Fatalf("poll = %d %v", code, out)
	}
	return out
}

func backendOf(t *testing.T, kind, path string) *store.Backend {
	t.Helper()
	if kind == "dir" {
		return openData(t, path)
	}
	b, err := store.Build(kind)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// drainOf starts a clean stop and returns when new work is refused.
func drainOf(t *testing.T, s *service, limit time.Duration) <-chan time.Duration {
	t.Helper()
	took := make(chan time.Duration, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), limit)
		defer cancel()
		started := time.Now()
		s.api.Drain(ctx)
		took <- time.Since(started)
	}()
	eventually(t, "new work is refused", func() bool {
		code, _, _ := post(t, s.URL+"/v1/jobs", "{") // 400 before, 503 after
		return code == http.StatusServiceUnavailable
	})
	return took
}

func TestCleanStopFinishesTheWork(t *testing.T) {
	for _, kind := range []string{"dir", "memory"} {
		t.Run(kind, func(t *testing.T) {
			atWorker, release := make(chan struct{}, 10), make(chan struct{})
			worker := serve(t, func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				atWorker <- struct{}{}
				<-release
				recognize(rawText)(w, r)
			})
			llm := serve(t, llmAnswer(fixedText))
			path := t.TempDir() + "/data"
			cfg := config.Config{Store: kind, QueueWorkers: 2, QueueBuffer: 8, CorrectAPIKey: apiKey}
			s := startOn(t, cfg, backendOf(t, kind, path), worker, llm)

			corrected := `{"audio_base64":"` + audioB64 + `","correct":true}`
			running := inBackground(t, s.URL+"/v1/transcribe", corrected)
			<-atWorker
			_, _, runningJob := post(t, s.URL+"/v1/jobs", corrected)
			<-atWorker
			_, _, waitingJob := post(t, s.URL+"/v1/jobs", corrected)
			waiting := inBackground(t, s.URL+"/v1/transcribe", validBody)
			upload := rawPost(t, s.URL, "/v1/jobs", validBody[:10], len(validBody))
			time.Sleep(100 * time.Millisecond) // the sync request and the upload are in

			stopped := drainOf(t, s, 20*time.Second)
			big := `{"audio_base64":"` + strings.Repeat("A", 24<<20) + `"}`
			for _, route := range routes {
				for _, body := range []string{validBody, big} {
					if code, header, out := post(t, s.URL+route, body); code != http.StatusServiceUnavailable || header.Get("Retry-After") == "" || out["error"] == nil {
						t.Errorf("%s during the stop = %d %v, want 503 with Retry-After", route, code, out)
					}
				}
			}
			for id, want := range map[any]string{runningJob["job_id"]: "running", waitingJob["job_id"]: "queued"} {
				if out := getJob(t, s.URL, id); out["status"] != want {
					t.Errorf("poll during the stop = %v, want %s", out, want)
				}
			}
			if code, _, _ := call(t, http.MethodGet, s.URL+"/healthz", ""); code != http.StatusOK {
				t.Errorf("healthz during the stop = %d", code)
			}
			_, _ = io.WriteString(upload, validBody[10:])
			_ = upload.SetReadDeadline(time.Now().Add(5 * time.Second))
			head := make([]byte, 12)
			if _, err := io.ReadFull(upload, head); err != nil || string(head) != "HTTP/1.1 202" {
				t.Errorf("a job that was being uploaded = %q, %v; want 202", head, err)
			}
			select {
			case <-stopped:
				t.Fatal("the stop did not wait for the running work")
			default:
			}

			close(release)
			for name, ch := range map[string]<-chan answer{"running": running, "waiting": waiting} {
				if a := <-ch; a.code != http.StatusOK || a.body["text"] != rawText {
					t.Errorf("the %s sync request = %d %v", name, a.code, a.body)
				}
			}
			if out := waitJob(t, s.URL, runningJob["job_id"]); out["corrected_text"] != fixedText {
				t.Errorf("the running job = %v", out)
			}
			if kind == "memory" {
				if out := waitJob(t, s.URL, waitingJob["job_id"]); out["status"] != "done" {
					t.Errorf("the waiting job = %v, want it finished before the end", out)
				}
			}
			<-stopped
			if kind == "memory" {
				left, _ := s.backend.Jobs.Unfinished(t.Context())
				if len(left) != 0 {
					t.Errorf("%d jobs did not finish", len(left))
				}
				return
			}

			left, _ := s.backend.Jobs.Unfinished(t.Context())
			if len(left) != 2 { // the waiting one and the uploaded one
				t.Fatalf("%d jobs stay, want 2", len(left))
			}
			for _, j := range left {
				if j.Status != job.StatusQueued || j.Attempts != 0 {
					t.Errorf("a waiting job stays %s with %d attempts", j.Status, j.Attempts)
				}
			}
			s.stop()
			next := startOn(t, cfg, openData(t, path), worker, llm)
			for _, j := range left {
				if out := waitJob(t, next.URL, j.ID); out["status"] != "done" {
					t.Errorf("after the start: %v", out)
				}
			}
		})
	}
}

func TestCleanStopOutOfTime(t *testing.T) {
	path := t.TempDir() + "/data"
	atWorker := make(chan struct{}, 10)
	worker := serve(t, func(_ http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		atWorker <- struct{}{}
		<-r.Context().Done()
	})
	cfg := config.Config{Store: "dir", QueueWorkers: 2, QueueBuffer: 8}
	s := startOn(t, cfg, openData(t, path), worker, worker)
	sync := inBackground(t, s.URL+"/v1/transcribe", validBody)
	_, _, submitted := post(t, s.URL+"/v1/jobs", validBody)
	<-atWorker
	<-atWorker

	if took := <-drainOf(t, s, time.Second); took > time.Second {
		t.Errorf("the stop took %v, the limit was 1s", took)
	}
	if a := <-sync; a.code != http.StatusServiceUnavailable || a.header.Get("Retry-After") == "" {
		t.Errorf("the cut sync request = %d %v, want 503 with Retry-After", a.code, a.body)
	}
	j := recordOf(t, s.backend, submitted["job_id"])
	if j.Status != job.StatusQueued || j.Attempts != 0 {
		t.Errorf("the cut job is %s with %d attempts, want queued with none", j.Status, j.Attempts)
	}
	s.stop()
	fast := serve(t, recognize(rawText))
	next := startOn(t, cfg, openData(t, path), fast, fast)
	if out := waitJob(t, next.URL, submitted["job_id"]); out["status"] != "done" {
		t.Errorf("after the start: %v", out)
	}
}

// The text is there already, so running out of time costs only its correction.
func TestCleanStopKeepsTheTextOfACutCorrection(t *testing.T) {
	atLLM := make(chan struct{}, 10)
	llm := serve(t, func(_ http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		atLLM <- struct{}{}
		<-r.Context().Done()
	})
	cfg := config.Config{Store: "dir", QueueWorkers: 2, QueueBuffer: 8, CorrectAPIKey: apiKey}
	s := startOn(t, cfg, openData(t, t.TempDir()+"/data"), serve(t, recognize(rawText)), llm)
	body := `{"audio_base64":"` + audioB64 + `","correct":true}`
	sync := inBackground(t, s.URL+"/v1/transcribe", body)
	_, _, submitted := post(t, s.URL+"/v1/jobs", body)
	<-atLLM
	<-atLLM
	<-drainOf(t, s, time.Second)

	for name, out := range map[string]map[string]any{"sync": (<-sync).body, "job": getJob(t, s.URL, submitted["job_id"])} {
		info, _ := out["correction"].(map[string]any)
		if out["text"] != rawText || info["status"] != "failed" || out["corrected_text"] != nil {
			t.Errorf("%s = %v, want the raw text and a failed correction", name, out)
		}
	}
}

func TestStopWhileTheWorkerIsDown(t *testing.T) {
	s := startOn(t, dirConfig(), openData(t, t.TempDir()+"/data"), "http://127.0.0.1:1", "http://127.0.0.1:1")
	_, _, submitted := post(t, s.URL+"/v1/jobs", validBody)
	eventually(t, "the job runs", func() bool {
		return recordOf(t, s.backend, submitted["job_id"]).Status == job.StatusRunning
	})
	if took := <-drainOf(t, s, 20*time.Second); took > 5*time.Second {
		t.Errorf("the stop waited %v for a worker that is down", took)
	}
	if j := recordOf(t, s.backend, submitted["job_id"]); j.Status != job.StatusQueued || j.Attempts != 0 {
		t.Errorf("the job is %s with %d attempts, want queued with none", j.Status, j.Attempts)
	}
}

func TestIdleServiceStopsAtOnce(t *testing.T) {
	for _, kind := range []string{"dir", "memory"} {
		worker := serve(t, recognize(rawText))
		cfg := dirConfig()
		cfg.Store = kind
		s := startOn(t, cfg, backendOf(t, kind, t.TempDir()+"/data"), worker, worker)
		started := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		s.api.Drain(ctx)
		cancel()
		if d := time.Since(started); d > time.Second {
			t.Errorf("%s: an idle service took %v to stop", kind, d)
		}
	}
}
