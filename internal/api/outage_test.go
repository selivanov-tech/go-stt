package api_test

import (
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/selivanov-tech/go-stt/internal/api"
	"github.com/selivanov-tech/go-stt/internal/job"
)

// switchable is a worker that can go away and come back at the same address.
type switchable struct {
	t    *testing.T
	addr string
	next http.Handler
	srv  *http.Server
}

func newSwitchable(t *testing.T, next http.Handler) *switchable {
	w := &switchable{t: t, addr: closedPort(t), next: next}
	w.start()
	t.Cleanup(func() { _ = w.srv.Close() })
	return w
}

func (w *switchable) start() {
	w.t.Helper()
	l, err := net.Listen("tcp", w.addr)
	if err != nil {
		w.t.Fatal(err)
	}
	w.srv = &http.Server{Handler: w.next}
	go func(srv *http.Server) { _ = srv.Serve(l) }(w.srv)
}

// refusedAtOnce sends short requests while the worker is away: each gets its answer, and
// none waits for the worker to come back.
func refusedAtOnce(t *testing.T, s *service) {
	t.Helper()
	for range 5 {
		ctx, cancel := context.WithTimeout(t.Context(), patience)
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, s.URL+"/v1/transcribe", strings.NewReader(validBody))
		code, _, out := send(t, req)
		cancel()
		if code != http.StatusBadGateway {
			t.Fatalf("a short request without a worker = %d %v, want 502", code, out)
		}
	}
}

// The worker is away for much longer than a job holds its slot for it. The recording waits
// outside, keeps what it has, and goes on when the worker is back.
func TestLongRecordingOutlastsAnOutage(t *testing.T) {
	api.SetPatience(t, 20*time.Millisecond, 5*time.Millisecond)
	f := newWindowWorker(map[string]float64{"long": 700})
	var worker *switchable
	gone := make(chan struct{})
	f.before = func(c windowCall) int {
		if c.offset == 220 {
			go func() { // no new connections; this answer still arrives
				_ = worker.srv.Shutdown(context.Background())
				close(gone)
			}()
			time.Sleep(20 * time.Millisecond)
		}
		return 0
	}
	worker = newSwitchable(t, f)
	cfg := longConfig()
	cfg.QueueWorkers, cfg.WorkerWait = 1, time.Hour
	s := startOn(t, cfg, openShared(t, t.TempDir()+"/data"), "http://"+worker.addr, "http://127.0.0.1:1")
	id := submitLong(t, s.URL, "long")
	<-gone
	waits := func() bool { // queued, with every window and every attempt it had
		j := recordOf(t, s.backend, id)
		return j.Status == job.StatusQueued && j.Attempts == 0 && !j.Suspect && j.Windows != nil && j.Windows.DoneS == 340
	}
	eventually(t, "the recording waits", waits)
	for end := time.Now().Add(500 * time.Millisecond); time.Now().Before(end); { // 25 times the patience
		refusedAtOnce(t, s)
		if !waits() {
			t.Fatalf("during the outage: %+v", recordOf(t, s.backend, id))
		}
	}
	if out := getJob(t, s.URL, id); out["status"] != "queued" || out["progress"].(map[string]any)["done_s"] != 340.0 {
		t.Errorf("during the outage the client sees %v", out)
	}
	worker.start()
	if out := waitJob(t, s.URL, id); out["status"] != "done" || out["text"] != spokenText(700) {
		t.Errorf("after the outage = %v %v, text right: %v", out["status"], out["error"], out["text"] == spokenText(700))
	}
	if n := f.seen(func(windowCall) bool { return true }); n != 8 {
		t.Errorf("%d calls, want 8: nothing is recognized again", n)
	}
}

func TestOutageHasALimit(t *testing.T) {
	api.SetPatience(t, 20*time.Millisecond, 5*time.Millisecond)
	cfg := longConfig()
	cfg.WorkerWait = 400 * time.Millisecond
	path := t.TempDir() + "/data"
	s := startOn(t, cfg, openShared(t, path), "http://"+nobody, "http://127.0.0.1:1")
	started := time.Now()
	out := waitJob(t, s.URL, submitLong(t, s.URL, "long"))
	if msg, _ := out["error"].(string); out["status"] != "failed" || out["error_code"] != "worker_unavailable" || !strings.Contains(msg, "400ms") {
		t.Errorf("job = %v, want failed worker_unavailable", out)
	}
	if d := time.Since(started); d < cfg.WorkerWait {
		t.Errorf("the job was given up after %v", d)
	}
	eventually(t, "the recording is gone", func() bool { return len(filesIn(t, path+"/audio")) == 0 })
}

// The worker dies under a job and stays away. The job has to run alone from now on, and it
// must not keep the others out while it waits.
func TestSuspectDoesNotBlockTheOthersDuringAnOutage(t *testing.T) {
	for _, kind := range []string{"stream", "JSON"} {
		t.Run(kind, func(t *testing.T) {
			api.SetPatience(t, time.Hour, 5*time.Millisecond)
			atWork := make(chan struct{}, 10)
			away := make(chan struct{})
			worker := newSwitchable(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/health" {
					return
				}
				_, _ = io.Copy(io.Discard, r.Body)
				select {
				case <-away:
					recognize(rawText)(w, r)
				default:
					atWork <- struct{}{}
					<-r.Context().Done()
				}
			}))
			cfg := longConfig()
			cfg.WorkerWait = time.Hour
			s := startOn(t, cfg, openShared(t, t.TempDir()+"/data"), "http://"+worker.addr, "http://127.0.0.1:1")
			var id string
			if kind == "stream" {
				id = submitLong(t, s.URL, "long")
			} else {
				_, _, out := post(t, s.URL+"/v1/jobs", validBody)
				id = out["job_id"].(string)
			}
			<-atWork
			_ = worker.srv.Close()
			eventually(t, "the job waits to run alone", func() bool {
				j := recordOf(t, s.backend, id)
				return j.Suspect && j.Status == job.StatusQueued && j.Attempts == 1
			})
			for range 20 {
				refusedAtOnce(t, s)
				time.Sleep(5 * time.Millisecond)
			}
			if j := recordOf(t, s.backend, id); j.Attempts != 1 {
				t.Errorf("%d attempts, want the one that the worker died under", j.Attempts)
			}
			close(away)
			worker.start()
			if kind == "JSON" {
				if out := waitJob(t, s.URL, id); out["text"] != rawText {
					t.Errorf("after the outage = %v", out)
				}
			}
		})
	}
}

func TestStopDuringAnOutage(t *testing.T) {
	api.SetPatience(t, 20*time.Millisecond, 5*time.Millisecond)
	path := t.TempDir() + "/data"
	cfg := longConfig()
	cfg.WorkerWait = time.Hour
	s := startOn(t, cfg, openShared(t, path), "http://"+nobody, "http://127.0.0.1:1")
	id := submitLong(t, s.URL, "long")
	waits := func() bool { j := recordOf(t, s.backend, id); return j.Status == job.StatusQueued && j.Attempts == 0 }
	time.Sleep(50 * time.Millisecond) // some tries; the outcome does not depend on it
	eventually(t, "the recording waits", waits)
	if took := <-drainOf(t, s, 10*patience); took > patience/2 {
		t.Errorf("the stop waited %v for a worker that is away", took)
	}
	eventually(t, "the job is queued for the next start", waits)
	s.stop()
	f := newWindowWorker(map[string]float64{"long": 300})
	s = startOn(t, cfg, openShared(t, path), serve(t, f.ServeHTTP), "http://127.0.0.1:1")
	if out := waitJob(t, s.URL, id); out["text"] != spokenText(300) {
		t.Errorf("after the start = %v %v", out["status"], out["error"])
	}
}
