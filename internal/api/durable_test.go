package api_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/selivanov-tech/go-stt/internal/api"
	"github.com/selivanov-tech/go-stt/internal/config"
	"github.com/selivanov-tech/go-stt/internal/job"
	"github.com/selivanov-tech/go-stt/internal/queue"
	"github.com/selivanov-tech/go-stt/internal/store"
)

// service is a server whose parts a test can reach and stop.
type service struct {
	*httptest.Server
	api     *api.Server
	backend *store.Backend
	bodies  *atomic.Int64 // requests whose body is being read or was read: they have a place
	active  *atomic.Int64 // requests whose handler has not returned
	stop    func()        // like a killed process: nothing is finished, the directory is free again
}

// startOn runs a server with the given store. With STT_STORE=dir it recovers first.
func startOn(t *testing.T, cfg config.Config, b *store.Backend, workerURL, llmURL string) *service {
	t.Helper()
	cfg.Profile, cfg.DefaultEngine = config.ProfileLocal, "python:mock"
	cfg.WorkerURL, cfg.CorrectBaseURL, cfg.CorrectModel = workerURL, llmURL, "test/model"
	q := queue.NewInProc(cfg.MaxInFlight(), cfg.MaxInFlight())
	s := api.NewServer(cfg, q, b.Jobs, api.WithAudio(b.Audio))
	if cfg.Durable() {
		if err := s.Recover(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	bodies, active, routes := new(atomic.Int64), new(atomic.Int64), s.Routes()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		active.Add(1)
		defer active.Add(-1)
		r.Body = &watchedBody{ReadCloser: r.Body, first: func() { bodies.Add(1) }}
		routes.ServeHTTP(w, r)
	}))
	stopped := false
	stop := func() {
		if stopped {
			return
		}
		stopped = true
		ts.CloseClientConnections()
		ts.Close()
		_ = q.Shutdown(context.Background())
		_ = b.Close()
	}
	t.Cleanup(stop)
	return &service{Server: ts, api: s, backend: b, bodies: bodies, active: active, stop: stop}
}

// watchedBody reports the first read, which follows the admission of the request.
type watchedBody struct {
	io.ReadCloser
	once  sync.Once
	first func()
}

func (b *watchedBody) Read(p []byte) (int, error) {
	b.once.Do(b.first)
	return b.ReadCloser.Read(p)
}

func openData(t *testing.T, path string) *store.Backend {
	t.Helper()
	b, err := store.OpenDir(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func serve(t *testing.T, h http.HandlerFunc) string {
	t.Helper()
	ts := httptest.NewServer(h)
	t.Cleanup(ts.Close)
	return ts.URL
}

func dirConfig() config.Config {
	return config.Config{Store: config.StoreDir, QueueWorkers: 1, QueueBuffer: 8}
}

// eventually waits for a condition.
func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(patience); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("not within %v: %s", patience, what)
		}
	}
}

// waitJobWithToken is waitJobAs with the patience of the other waits.
func waitJobWithToken(t *testing.T, base string, id any) (out map[string]any) {
	t.Helper()
	eventually(t, "the job ends", func() bool {
		_, _, out = call(t, http.MethodGet, base+"/v1/jobs/"+id.(string), "", "Bearer "+botToken)
		return out["status"] == "done" || out["status"] == "failed"
	})
	return out
}

func filesIn(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range entries {
		out = append(out, e.Name())
	}
	return out
}

func recordOf(t *testing.T, b *store.Backend, id any) job.Job {
	t.Helper()
	j, err := b.Jobs.Get(t.Context(), id.(string))
	if err != nil {
		t.Fatal(err)
	}
	return j
}

// Every state a killed process can leave behind.
func TestRecoveryAfterEveryPointOfDeath(t *testing.T) {
	path := t.TempDir() + "/data"
	b := openData(t, path)
	now := time.Now()
	seed := func(id string, withAudio bool, j job.Job) {
		j.ID, j.CreatedAt, j.Params = id, now, job.Params{Engine: "python:mock"}
		j.Audio.Key = id
		if withAudio {
			if err := b.Audio.Put(t.Context(), id, strings.NewReader(audioB64), int64(len(audioB64))); err != nil {
				t.Fatal(err)
			}
		}
		if j.Status == "" {
			return // died between the audio and the job
		}
		if err := b.Jobs.Put(t.Context(), j); err != nil {
			t.Fatal(err)
		}
	}
	done := &job.Result{CorrectedText: "kept"}
	seed("orphan", true, job.Job{})
	seed("queued", true, job.Job{Status: job.StatusQueued})
	seed("running1", true, job.Job{Status: job.StatusRunning, Attempts: 1})
	seed("running2", true, job.Job{Status: job.StatusRunning, Attempts: 2})
	seed("running3", true, job.Job{Status: job.StatusRunning, Attempts: 3})
	seed("done", true, job.Job{Status: job.StatusDone, FinishedAt: now, Result: done})
	seed("expired", true, job.Job{Status: job.StatusDone, FinishedAt: now.Add(-2 * time.Hour), Result: done})
	seed("noaudio", false, job.Job{Status: job.StatusQueued})
	seed("waitedlong", true, job.Job{Status: job.StatusQueued, StartedAt: now.Add(-100 * time.Hour)})
	_ = b.Close()

	var calls atomic.Int32
	worker := serve(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		recognize(rawText)(w, r)
	})
	s := startOn(t, dirConfig(), openData(t, path), worker, worker)

	for id, attempts := range map[string]int{"queued": 1, "running1": 2, "running2": 3, "waitedlong": 1} {
		if out := waitJob(t, s.URL, id); out["status"] != "done" || out["text"] != rawText {
			t.Errorf("%s = %v, want done", id, out)
		}
		if got := recordOf(t, s.backend, id).Attempts; got != attempts {
			t.Errorf("%s took %d attempts, want %d", id, got, attempts)
		}
	}
	if out := waitJob(t, s.URL, "running3"); out["status"] != "failed" || !strings.Contains(out["error"].(string), "gave up after 3 attempts") {
		t.Errorf("a job out of attempts = %v", out)
	}
	if out := waitJob(t, s.URL, "noaudio"); out["status"] != "failed" || !strings.Contains(out["error"].(string), "audio") {
		t.Errorf("a job without its audio = %v", out)
	}
	if out := waitJob(t, s.URL, "done"); out["corrected_text"] != "kept" {
		t.Errorf("a finished job = %v", out)
	}
	for _, id := range []string{"orphan", "expired"} {
		if resp, err := http.Get(s.URL + "/v1/jobs/" + id); err != nil || resp.StatusCode != http.StatusNotFound {
			t.Errorf("%s = %v, %v; want 404", id, resp, err)
		} else {
			_ = resp.Body.Close()
		}
	}
	eventually(t, "no audio is left", func() bool { return len(filesIn(t, path+"/audio")) == 0 })
	if calls.Load() != 4 {
		t.Errorf("%d transcriptions, want 4", calls.Load())
	}
}

// The parameters, the consumer and the audio of a job go through the disk unchanged.
func TestAStoredJobRunsAsItWasSent(t *testing.T) {
	path := t.TempDir() + "/data"
	stuck := make(chan struct{})
	first := startOn(t, withTokens(t, dirConfig()), openData(t, path), serve(t, func(_ http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case <-r.Context().Done():
		case <-stuck:
		}
	}), "http://127.0.0.1:1")
	defer close(stuck)
	body := `{"audio_base64":"not base64 at all","audio_url":"http://x/?sig=1","language":"ru","model":"m1","engine":"mock"}`
	_, _, submitted := call(t, http.MethodPost, first.URL+"/v1/jobs", body, "Bearer "+botToken)
	id := submitted["job_id"]
	eventually(t, "the job runs", func() bool { return recordOf(t, first.backend, id).Status == job.StatusRunning })
	first.stop()

	got := make(chan map[string]any, 1)
	second := startOn(t, withTokens(t, dirConfig()), openData(t, path), serve(t, func(w http.ResponseWriter, r *http.Request) {
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		got <- req
		recognize(rawText)(w, r)
	}), "http://127.0.0.1:1")
	waitJobWithToken(t, second.URL, id)
	want := map[string]any{"audio_base64": "not base64 at all", "audio_url": "http://x/?sig=1", "language": "ru", "model": "m1", "engine": "mock"}
	if req := <-got; !maps.Equal(req, want) {
		t.Errorf("the worker got %v, want %v", req, want)
	}
	if j := recordOf(t, second.backend, id); j.Consumer != "bot" || j.Audio.URL != "" {
		t.Errorf("consumer %q, URL %q; want bot and no URL after the end", j.Consumer, j.Audio.URL)
	}
}

// The record holds more than the API may show.
func TestJobAnswerHasOnlyTheOldFields(t *testing.T) {
	ts := startServer(t, withTokens(t, config.Config{QueueWorkers: 1, CorrectAPIKey: apiKey}), func(w http.ResponseWriter, r *http.Request) {
		fakeResult := `{"text":"hello world","engine":"mock","model":"echo","latency_ms":1,"detected_language":"en","audio_duration_s":1.5,"segments":[{"start":0,"end":1.5,"text":"hello world"}]}`
		_, _ = io.WriteString(w, fakeResult)
	}, llmAnswer("Hello, world."))
	_, _, submitted := call(t, http.MethodPost, ts.URL+"/v1/jobs", `{"audio_base64":"x","audio_path":"/a","correct":true,"language":"en"}`, "Bearer "+botToken)
	if got := slices.Sorted(maps.Keys(submitted)); !slices.Equal(got, []string{"job_id", "status"}) {
		t.Errorf("202 has the fields %v", got)
	}
	out := waitJobWithToken(t, ts.URL, submitted["job_id"])
	want := []string{"audio_duration_s", "corrected_text", "correction", "detected_language", "engine", "job_id", "latency_ms", "model", "segments", "status", "text"}
	if got := slices.Sorted(maps.Keys(out)); !slices.Equal(got, want) {
		t.Errorf("a finished job has the fields %v, want %v", got, want)
	}
}

// cutConnections answers the first n requests with a broken connection, as a worker
// that dies on the recording.
func cutConnections(n int32, calls *atomic.Int32) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if calls.Add(1) <= n {
			if conn, _, err := w.(http.Hijacker).Hijack(); err == nil {
				_ = conn.Close()
			}
			return
		}
		recognize(rawText)(w, r)
	}
}

func TestLostWorker(t *testing.T) {
	cases := []struct {
		name, store string
		cuts        int32
		status      string
		calls       int32
	}{
		{"dir, one cut", "dir", 1, "done", 2},
		{"dir, every call cut", "dir", 100, "failed", 3},
		{"memory", "memory", 1, "failed", 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			cfg := dirConfig()
			cfg.Store = tc.store
			b := openData(t, t.TempDir()+"/data")
			s := startOn(t, cfg, b, serve(t, cutConnections(tc.cuts, &calls)), "http://127.0.0.1:1")
			_, _, submitted := post(t, s.URL+"/v1/jobs", validBody)
			out := waitJob(t, s.URL, submitted["job_id"])
			if out["status"] != tc.status || calls.Load() != tc.calls {
				t.Fatalf("job = %v after %d calls, want %s after %d", out, calls.Load(), tc.status, tc.calls)
			}
			if msg, _ := out["error"].(string); tc.store == "dir" && tc.status == "failed" && !strings.Contains(msg, "gave up after 3 attempts") {
				t.Errorf("error = %q, want the reason", msg)
			}
			eventually(t, "the audio is gone", func() bool { keys, _ := b.Audio.Keys(t.Context()); return len(keys) == 0 })
		})
	}
}

// nobody refuses every connection: the port is reserved and nothing listens there.
const nobody = "127.0.0.1:1"

// closedPort returns an address that refuses connections until somebody listens there.
// The system gives ports of this range to nobody who did not ask for that very one.
func closedPort(t *testing.T) string {
	t.Helper()
	for {
		addr := fmt.Sprintf("127.0.0.1:%d", 10000+rand.IntN(20000))
		if l, err := net.Listen("tcp", addr); err == nil {
			_ = l.Close()
			return addr
		}
	}
}

func TestUnreachableWorker(t *testing.T) {
	t.Run("dir, never back", func(t *testing.T) {
		api.SetPatience(t, 700*time.Millisecond, 20*time.Millisecond)
		s := startOn(t, dirConfig(), openData(t, t.TempDir()+"/data"), "http://"+nobody, "http://"+nobody)
		started := time.Now()
		_, _, submitted := post(t, s.URL+"/v1/jobs", validBody)
		out := waitJob(t, s.URL, submitted["job_id"])
		if d := time.Since(started); out["status"] != "failed" || d < 700*time.Millisecond {
			t.Fatalf("job = %v after %v, want failed after the patience", out, d)
		}
	})
	t.Run("memory", func(t *testing.T) {
		api.SetPatience(t, time.Hour, 20*time.Millisecond) // a job that waited would never end here
		b, _ := store.Build("memory")
		s := startOn(t, config.Config{QueueWorkers: 1}, b, "http://"+nobody, "http://"+nobody)
		_, _, submitted := post(t, s.URL+"/v1/jobs", validBody)
		if out := waitJob(t, s.URL, submitted["job_id"]); out["status"] != "failed" {
			t.Fatalf("job = %v, want failed at once", out)
		}
	})
	t.Run("dir, back in time", func(t *testing.T) {
		api.SetPatience(t, time.Hour, 20*time.Millisecond)
		addr := closedPort(t)
		s := startOn(t, dirConfig(), openData(t, t.TempDir()+"/data"), "http://"+addr, "http://"+addr)
		_, _, submitted := post(t, s.URL+"/v1/jobs", validBody)
		eventually(t, "the job runs", func() bool {
			return recordOf(t, s.backend, submitted["job_id"]).Status == job.StatusRunning
		})
		time.Sleep(100 * time.Millisecond) // for some refused calls; the test does not fail without them
		l, err := net.Listen("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		worker := &http.Server{Handler: recognize(rawText)}
		go func() { _ = worker.Serve(l) }()
		defer func() { _ = worker.Close() }()
		if out := waitJob(t, s.URL, submitted["job_id"]); out["status"] != "done" {
			t.Fatalf("job = %v, want done", out)
		}
		if n := recordOf(t, s.backend, submitted["job_id"]).Attempts; n != 1 {
			t.Fatalf("%d attempts, want 1: the worker never saw the audio before", n)
		}
	})
}

func TestFinishedJobsExpireOnlyInTheDirectory(t *testing.T) {
	const ttl = 300 * time.Millisecond
	worker := serve(t, recognize(rawText))
	for _, kind := range []string{"dir", "memory"} {
		t.Run(kind, func(t *testing.T) {
			path := t.TempDir() + "/data"
			cfg := dirConfig()
			cfg.Store, cfg.JobTTL = kind, ttl
			b := backendOf(t, kind, path)
			// A poll can come too late to see the finished job, so the store reports it.
			finished := make(chan time.Time, 1)
			b.Jobs = failingJobs{b.Jobs, func(j job.Job) bool {
				if j.Status == job.StatusDone {
					finished <- j.FinishedAt
				}
				return false
			}}
			s := startOn(t, cfg, b, worker, worker)
			code, _, submitted := post(t, s.URL+"/v1/jobs", validBody)
			if code != http.StatusAccepted {
				t.Fatalf("submit = %d %v", code, submitted)
			}
			at := <-finished
			status := func() int {
				code, _, _ := call(t, http.MethodGet, s.URL+"/v1/jobs/"+submitted["job_id"].(string), "")
				return code
			}
			if kind == "memory" {
				time.Sleep(3 * ttl)
				if code := status(); code != http.StatusOK {
					t.Fatalf("a job in memory = %d after the limit, want 200", code)
				}
				return
			}
			eventually(t, "the job is gone", func() bool { return status() == http.StatusNotFound })
			if age := time.Since(at); age < ttl {
				t.Errorf("the job is gone %v after its end, want %v or more", age, ttl)
			}
			if left := filesIn(t, path+"/jobs"); len(left) != 0 {
				t.Fatalf("files stay: %v", left)
			}
		})
	}
}

// More jobs than the new limits allow are all recovered, and new requests wait their turn.
func TestRecoveryBeyondTheLimits(t *testing.T) {
	path := t.TempDir() + "/data"
	b := openData(t, path)
	for i := range 12 {
		id := fmt.Sprintf("job%02d", i)
		_ = b.Audio.Put(t.Context(), id, strings.NewReader(audioB64), int64(len(audioB64)))
		if err := b.Jobs.Put(t.Context(), job.Job{ID: id, Status: job.StatusQueued, CreatedAt: time.Now(), Params: job.Params{Engine: "mock"}, Audio: job.Audio{Key: id}}); err != nil {
			t.Fatal(err)
		}
	}
	_ = b.Close()
	release := make(chan struct{})
	worker := serve(t, func(w http.ResponseWriter, r *http.Request) {
		<-release
		recognize(rawText)(w, r)
	})
	s := startOn(t, config.Config{Store: "dir", QueueWorkers: 1, QueueBuffer: 1}, openData(t, path), worker, worker)
	if code, _, _ := post(t, s.URL+"/v1/jobs", validBody); code != http.StatusTooManyRequests {
		t.Errorf("a new job beside the backlog = %d, want 429", code)
	}
	close(release)
	for i := range 12 {
		if out := waitJob(t, s.URL, fmt.Sprintf("job%02d", i)); out["status"] != "done" {
			t.Errorf("job %d = %v", i, out)
		}
	}
	untilServed(t, s.URL)
}

var errDisk = errors.New("no space left on device")

type failingJobs struct {
	store.Jobs
	fail func(j job.Job) bool
}

func (f failingJobs) Put(ctx context.Context, j job.Job) error {
	if f.fail(j) {
		return errDisk
	}
	return f.Jobs.Put(ctx, j)
}

type failingAudio struct{ store.Audio }

func (failingAudio) Put(context.Context, string, io.Reader, int64) error { return errDisk }

func TestAJobThatCannotBeStoredIsRefused(t *testing.T) {
	worker := serve(t, recognize(rawText))
	for _, broken := range []string{"jobs", "audio"} {
		t.Run(broken, func(t *testing.T) {
			path := t.TempDir() + "/data"
			b := openData(t, path)
			if broken == "jobs" {
				b.Jobs = failingJobs{b.Jobs, func(job.Job) bool { return true }}
			} else {
				b.Audio = failingAudio{b.Audio}
			}
			s := startOn(t, config.Config{Store: "dir", QueueWorkers: 1}, b, worker, worker)
			for range 3 { // the only place must be free again each time
				code, header, out := post(t, s.URL+"/v1/jobs", validBody)
				if code != http.StatusServiceUnavailable || header.Get("Retry-After") == "" || out["job_id"] != nil {
					t.Fatalf("submit = %d %v, want 503 with Retry-After", code, out)
				}
			}
			if code, _, _ := post(t, s.URL+"/v1/transcribe", validBody); code != http.StatusOK {
				t.Errorf("sync = %d, want 200: it needs no store", code)
			}
			if left := append(filesIn(t, path+"/jobs"), filesIn(t, path+"/audio")...); len(left) != 0 {
				t.Errorf("a refused job left %v", left)
			}
		})
	}
}

func TestOutcomeIsStoredAgainAfterAFailure(t *testing.T) {
	api.SetPatience(t, time.Second, 10*time.Millisecond)
	worker := serve(t, recognize(rawText))
	for failures, want := range map[int32]job.Status{2: job.StatusDone, 100: job.StatusRunning} {
		b := openData(t, t.TempDir()+"/data")
		var tried atomic.Int32
		b.Jobs = failingJobs{b.Jobs, func(j job.Job) bool { return j.Status == job.StatusDone && tried.Add(1) <= failures }}
		s := startOn(t, dirConfig(), b, worker, worker)
		_, _, submitted := post(t, s.URL+"/v1/jobs", validBody)
		eventually(t, "three attempts to store", func() bool { return tried.Load() == 3 })
		untilServedSync(t, s.URL)
		eventually(t, "the state "+string(want), func() bool { return recordOf(t, b, submitted["job_id"]).Status == want })
		if keys, _ := b.Audio.Keys(t.Context()); want == job.StatusRunning && len(keys) != 1 {
			t.Errorf("a job without a stored outcome lost its audio")
		}
	}
}

func untilServedSync(t *testing.T, base string) {
	t.Helper()
	eventually(t, "a sync request is served", func() bool {
		code, _, _ := post(t, base+"/v1/transcribe", validBody)
		return code == http.StatusOK
	})
}
