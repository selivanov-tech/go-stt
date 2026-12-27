package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// The tests below run the built binary as a process of its own, so a kill is a real
// one. Only the worker and the LLM are fakes.

const (
	serviceToken = "0123456789abcdef0123456789abcdef"
	correctKey   = "fake-key-of-the-llm"
)

// patience is how long a test waits for an event. It only bounds a hang, so it is far
// above what a slow machine needs.
const patience = time.Minute

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// stage is the binary, its fakes and everything a log must not hold.
type stage struct {
	t        *testing.T
	bin      string
	home     string // working directory, HOME and TMPDIR of every process
	data     string
	worker   *httptest.Server
	llm      *httptest.Server
	atWorker chan string   // the audio of a call that reached the worker
	release  chan struct{} // the worker answers when it is closed
	private  []string
	logs     syncBuffer
}

func newStage(t *testing.T) *stage {
	t.Helper()
	if testing.Short() {
		t.Skip("builds and starts the service")
	}
	st := &stage{t: t, home: t.TempDir(), atWorker: make(chan string, 100), release: make(chan struct{})}
	st.bin = filepath.Join(t.TempDir(), "go-stt")
	st.data = filepath.Join(t.TempDir(), "private-place")
	st.private = []string{serviceToken, correctKey, st.data}
	if out, err := exec.CommandContext(t.Context(), "go", "build", "-o", st.bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	st.worker = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Audio string `json:"audio_base64"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		st.atWorker <- req.Audio
		select {
		case <-st.release:
		case <-r.Context().Done():
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"text": "spoken words of " + req.Audio, "engine": "fake"})
	}))
	st.llm = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"choices":[{"message":{"content":"Corrected words of somebody."},"finish_reason":"stop"}]}`)
	}))
	t.Cleanup(func() {
		st.worker.CloseClientConnections()
		st.worker.Close()
		st.llm.Close()
		log := st.logs.String()
		for _, private := range append(st.private, "poken words", "orrected words") {
			if strings.Contains(log, private) {
				t.Errorf("a log holds private data: %q", private)
			}
		}
		if t.Failed() {
			t.Logf("logs:\n%s", log)
		}
	})
	return st
}

type process struct {
	st     *stage
	cmd    *exec.Cmd
	url    string
	exited chan struct{}
}

// launch starts the binary without waiting for it to serve.
func (st *stage) launch(env ...string) *process {
	st.t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		st.t.Fatal(err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	p := &process{st: st, url: "http://" + addr, exited: make(chan struct{})}
	p.cmd = exec.CommandContext(context.WithoutCancel(st.t.Context()), st.bin)
	p.cmd.Dir, p.cmd.Stderr = st.home, &st.logs
	p.cmd.Env = append([]string{ // nothing from the environment of the test
		"HOME=" + st.home, "TMPDIR=" + st.home, "STT_ADDR=" + addr, "STT_WORKER_URL=" + st.worker.URL,
		"STT_TOKENS=bot:" + serviceToken, "STT_CORRECT_API_KEY=" + correctKey, "STT_CORRECT_BASE_URL=" + st.llm.URL,
		"STT_QUEUE_WORKERS=1", "STT_QUEUE_BUFFER=16",
	}, env...)
	if err := p.cmd.Start(); err != nil {
		st.t.Fatal(err)
	}
	go func() { _ = p.cmd.Wait(); close(p.exited) }()
	st.t.Cleanup(func() { _ = p.cmd.Process.Kill(); <-p.exited })
	return p
}

func (st *stage) start(env ...string) *process {
	st.t.Helper()
	for {
		seen := len(st.logs.String())
		p := st.launch(env...)
		if st.serves(p) {
			return p
		}
		// Another process can take the free port before the service does.
		if !strings.Contains(st.logs.String()[seen:], "address already in use") {
			st.t.Fatal("the service ended at its start")
		}
	}
}

// serves waits until the process answers, or returns false when it ended instead.
func (st *stage) serves(p *process) (up bool) {
	st.t.Helper()
	st.within("the service comes up", func() bool {
		select {
		case <-p.exited:
			return true
		default:
		}
		resp, err := http.Get(p.url + "/healthz")
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		up = true
		return true
	})
	return up
}

func (st *stage) startDir(env ...string) *process {
	return st.start(append([]string{"STT_STORE=dir", "STT_DATA_DIR=" + st.data}, env...)...)
}

func (st *stage) within(what string, ok func() bool) {
	st.t.Helper()
	for deadline := time.Now().Add(patience); !ok(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			st.t.Fatalf("not within %v: %s", patience, what)
		}
	}
}

func (st *stage) files(dir string) int {
	st.t.Helper()
	entries, err := os.ReadDir(filepath.Join(st.data, dir))
	if err != nil {
		st.t.Fatal(err)
	}
	return len(entries)
}

func (p *process) call(method, path, body string) (int, http.Header, map[string]any) {
	req, err := http.NewRequest(method, p.url+path, strings.NewReader(body))
	if err != nil {
		p.st.t.Error(err)
		return 0, nil, nil
	}
	req.Header.Set("Authorization", "Bearer "+serviceToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		p.st.t.Errorf("%s %s: %v", method, path, err)
		return 0, nil, nil
	}
	defer func() { _ = resp.Body.Close() }()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	_, _ = io.Copy(io.Discard, resp.Body) // or the connection is not used again
	return resp.StatusCode, resp.Header, out
}

func request(audio string) string {
	return fmt.Sprintf(`{"audio_base64":%q,"correct":true}`, audio)
}

func (p *process) submit(audio string) string {
	p.st.t.Helper()
	code, _, out := p.call(http.MethodPost, "/v1/jobs", request(audio))
	id, _ := out["job_id"].(string)
	if code != http.StatusAccepted || id == "" {
		p.st.t.Fatalf("submit = %d %v", code, out)
	}
	p.st.private = append(p.st.private, id, audio)
	return id
}

func (p *process) finished(id string) map[string]any {
	p.st.t.Helper()
	out := p.poll(id)
	if out["status"] != "done" && out["status"] != "failed" {
		p.st.t.Fatalf("the job did not end: %v", out)
	}
	return out
}

// poll returns the last answer about a job: the finished one, unless something broke.
func (p *process) poll(id string) (out map[string]any) {
	for deadline := time.Now().Add(patience); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		var code int
		code, _, out = p.call(http.MethodGet, "/v1/jobs/"+id, "")
		if code != http.StatusOK || out["status"] == "done" || out["status"] == "failed" {
			break
		}
	}
	return out
}

func (p *process) kill() {
	_ = p.cmd.Process.Signal(syscall.SIGKILL)
	<-p.exited
}

func TestKilledServiceLosesNoJob(t *testing.T) {
	st := newStage(t)
	first := st.startDir()
	jobs := map[string]string{}
	for i := range 4 {
		audio := fmt.Sprintf("c291bmQtb2YtYS1jbGlw%04d", i)
		jobs[first.submit(audio)] = audio
	}
	<-st.atWorker // one runs, three wait
	first.kill()
	if jobFiles, audio := st.files("jobs"), st.files("audio"); jobFiles != 4 || audio != 4 {
		t.Fatalf("after the kill: %d jobs and %d recordings, want 4 and 4", jobFiles, audio)
	}

	close(st.release)
	second := st.startDir()
	for id, audio := range jobs {
		out := second.finished(id)
		if out["status"] != "done" || out["text"] != "spoken words of "+audio || out["corrected_text"] != "Corrected words of somebody." {
			t.Errorf("job = %v, want its own text", out)
		}
	}
	st.within("every recording is gone", func() bool { return st.files("audio") == 0 })

	// The finished texts live through one more kill.
	second.kill()
	third := st.startDir()
	for id, audio := range jobs {
		if _, _, out := third.call(http.MethodGet, "/v1/jobs/"+id, ""); out["text"] != "spoken words of "+audio {
			t.Errorf("after another start: %v", out)
		}
	}
}

func TestJobThatKeepsKillingTheServiceIsGivenUp(t *testing.T) {
	st := newStage(t)
	p := st.startDir()
	id := p.submit("c291bmQtdGhhdC1raWxscw")
	for range 2 {
		<-st.atWorker
		p.kill()
		p = st.startDir()
	}
	<-st.atWorker // the third attempt
	p.kill()
	p = st.startDir()
	out := p.finished(id)
	if msg, _ := out["error"].(string); out["status"] != "failed" || !strings.Contains(msg, "gave up after 3 attempts") {
		t.Fatalf("job = %v, want it given up", out)
	}
	if n := len(st.atWorker); n != 0 {
		t.Errorf("%d more calls reached the worker", n)
	}
	if n := st.files("audio"); n != 0 {
		t.Errorf("%d recordings stay", n)
	}
}

func TestCleanStopOfTheProcess(t *testing.T) {
	for _, kind := range []string{"dir", "memory"} {
		t.Run(kind, func(t *testing.T) {
			st := newStage(t)
			limit := "STT_DRAIN_TIMEOUT=10m" // far beyond patience: the end must come from the work
			start := func() *process { return st.start(limit) }
			if kind == "dir" {
				start = func() *process { return st.startDir(limit) }
			}
			p := start()
			type answer struct {
				code int
				out  map[string]any
			}
			syncAnswer := make(chan answer, 1)
			go func() {
				code, _, out := p.call(http.MethodPost, "/v1/transcribe", request("c3luYy1zb3VuZA"))
				syncAnswer <- answer{code, out}
			}()
			<-st.atWorker // holds the only slot
			waiting := p.submit("d2FpdGluZy1zb3VuZA")

			_ = p.cmd.Process.Signal(syscall.SIGTERM)
			st.within("new requests are refused", func() bool {
				code, header, _ := p.call(http.MethodPost, "/v1/jobs", "{") // 400 before the stop
				return code == http.StatusServiceUnavailable && header.Get("Retry-After") != ""
			})
			if code, header, _ := p.call(http.MethodPost, "/v1/transcribe", request("x")); code != http.StatusServiceUnavailable || header.Get("Retry-After") == "" {
				t.Errorf("a sync request during the stop = %d, want 503 with Retry-After", code)
			}
			if code, _, out := p.call(http.MethodGet, "/v1/jobs/"+waiting, ""); code != http.StatusOK || out["status"] != "queued" {
				t.Errorf("a poll during the stop = %d %v", code, out)
			}
			lastPoll := make(chan map[string]any, 1)
			if kind == "memory" { // the text is there for 2s only, so the poll starts before
				go func() { lastPoll <- p.poll(waiting) }()
			}
			close(st.release)
			if a := <-syncAnswer; a.code != http.StatusOK || a.out["text"] != "spoken words of c3luYy1zb3VuZA" {
				t.Errorf("the running sync request = %d %v", a.code, a.out)
			}
			if kind == "memory" {
				if out := <-lastPoll; out["status"] != "done" {
					t.Errorf("the waiting job = %v, want it finished before the end", out)
				}
			}
			select {
			case <-p.exited:
			case <-time.After(patience):
				t.Fatal("the process did not end by itself")
			}
			if code := p.cmd.ProcessState.ExitCode(); code != 0 {
				t.Errorf("exit code %d, want 0", code)
			}
			if kind == "dir" {
				if out := start().finished(waiting); out["status"] != "done" {
					t.Errorf("the waiting job after the start = %v", out)
				}
			}
		})
	}
}

func TestCleanStopKeepsItsLimit(t *testing.T) {
	st := newStage(t)
	p := st.startDir("STT_DRAIN_TIMEOUT=2s")
	id := p.submit("c291bmQtdGhhdC1oYW5ncw")
	<-st.atWorker
	started := time.Now()
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	<-p.exited
	// The worker never answers, and the default limit is 30s: 2s must have been applied.
	if d := time.Since(started); d > 20*time.Second || d < time.Second {
		t.Errorf("the process ended after %v, the limit was 2s", d)
	}
	close(st.release)
	if out := st.startDir().finished(id); out["status"] != "done" {
		t.Errorf("the cut job after the start = %v", out)
	}
}

func TestSecondInstanceRefusesToStart(t *testing.T) {
	st := newStage(t)
	first := st.startDir()
	second := st.launch("STT_STORE=dir", "STT_DATA_DIR="+st.data)
	select {
	case <-second.exited:
	case <-time.After(patience):
		t.Fatal("the second instance runs")
	}
	if code := second.cmd.ProcessState.ExitCode(); code != 1 || !strings.Contains(st.logs.String(), "another instance is using it") {
		t.Errorf("exit code %d, want 1 and the reason", code)
	}
	if code, _, _ := first.call(http.MethodGet, "/healthz", ""); code != http.StatusOK {
		t.Errorf("the first instance = %d", code)
	}
}

// A supervised worker outlives a killed service; it must not keep the directory locked.
func TestSupervisedWorkerDoesNotHoldTheLock(t *testing.T) {
	st := newStage(t)
	close(st.release) // the fake worker answers the health check
	first := st.startDir("STT_WORKER_AUTOSTART=true", "STT_WORKER_CMD=/bin/sleep 5", "STT_WORKER_DIR="+st.home)
	first.kill()
	st.startDir()
}

// A port that is taken stops the start before a job loses an attempt.
func TestTakenPortCostsNoAttempt(t *testing.T) {
	st := newStage(t)
	p := st.startDir()
	id := p.submit("c291bmQtb2YtYS1jbGlw")
	<-st.atWorker
	p.kill()
	for range 4 {
		again := st.launch("STT_STORE=dir", "STT_DATA_DIR="+st.data, "STT_ADDR="+strings.TrimPrefix(st.worker.URL, "http://"))
		<-again.exited
	}
	close(st.release)
	if out := st.startDir().finished(id); out["status"] != "done" {
		t.Errorf("job = %v", out)
	}
}

func TestMemoryStoreWritesNothing(t *testing.T) {
	st := newStage(t)
	close(st.release)
	p := st.start("STT_STORE=memory", "STT_DATA_DIR="+st.data)
	if out := p.finished(p.submit("c291bmQtb2YtYS1jbGlw")); out["status"] != "done" {
		t.Fatalf("job = %v", out)
	}
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	<-p.exited
	if _, err := os.Stat(st.data); !os.IsNotExist(err) {
		t.Errorf("the data directory exists: %v", err)
	}
	_ = filepath.WalkDir(st.home, func(path string, _ fs.DirEntry, _ error) error {
		if path != st.home {
			t.Errorf("the service wrote %s", path)
		}
		return nil
	})
}
