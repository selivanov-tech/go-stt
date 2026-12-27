package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// windowedWorker recognizes a recording of the given length in which "wn" is spoken at
// n/2 seconds. It opens the file as the real one does. decide is called for every request
// with the number of times this very piece was asked for; true means no answer.
type windowedWorker struct {
	*httptest.Server
	length float64
	mu     sync.Mutex
	asked  map[string]int
	after  func(piece string, times int) // called when an answer has left
}

func newWindowedWorker(t *testing.T, length float64, decide func(piece string, times int) bool) *windowedWorker {
	t.Helper()
	ww := &windowedWorker{length: length, asked: map[string]int{}}
	ww.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Path     string  `json:"audio_path"`
			Offset   float64 `json:"offset_s"`
			Duration float64 `json:"duration_s"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		piece := r.URL.Path
		if piece == "/transcribe" {
			piece = fmt.Sprint(req.Offset)
		}
		ww.mu.Lock()
		ww.asked[piece]++
		times := ww.asked[piece]
		ww.mu.Unlock()
		if decide(piece, times) {
			<-r.Context().Done()
			return
		}
		if _, err := os.Stat(req.Path); err != nil {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		out := map[string]any{"duration_s": length, "seek": true}
		if r.URL.Path == "/transcribe" {
			end := min(req.Offset+req.Duration, length)
			words := []map[string]any{}
			for n := 0; float64(n)/2+0.4 <= end; n++ {
				if at := float64(n) / 2; at >= req.Offset {
					words = append(words, map[string]any{"start": at, "end": at + 0.4, "text": fmt.Sprintf("w%d", n)})
				}
			}
			out = map[string]any{"text": "", "engine": "fake", "offset_s": req.Offset, "duration_s": req.Duration, "words": words,
				"audio_duration_s": end - req.Offset, "end_of_audio": end >= length}
		}
		_ = json.NewEncoder(w).Encode(out)
		_ = http.NewResponseController(w).Flush()
		if ww.after != nil {
			ww.after(piece, times)
		}
	}))
	t.Cleanup(func() { ww.CloseClientConnections(); ww.Close() })
	return ww
}

func (ww *windowedWorker) text() string {
	var words []string
	for n := 0; float64(n)/2+0.4 <= ww.length; n++ {
		words = append(words, fmt.Sprintf("w%d", n))
	}
	return strings.Join(words, " ")
}

func (st *stage) startLong(ww *windowedWorker, env ...string) *process {
	st.t.Helper()
	return st.startDir(append([]string{"STT_WORKER_URL=" + ww.URL, "STT_WORKER_AUDIO_DIR=" + filepath.Join(st.data, "audio")}, env...)...)
}

func (p *process) stream(body io.Reader, size int64, query string) (int, map[string]any) {
	req, err := http.NewRequest(http.MethodPost, p.url+"/v1/jobs"+query, body)
	if err != nil {
		p.st.t.Error(err)
		return 0, nil
	}
	req.ContentLength = size
	req.Header.Set("Authorization", "Bearer "+serviceToken)
	req.Header.Set("Content-Type", "audio/mp4")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		p.st.t.Errorf("stream: %v", err)
		return 0, nil
	}
	defer func() { _ = resp.Body.Close() }()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func (p *process) submitLong() string {
	p.st.t.Helper()
	code, out := p.stream(strings.NewReader("sound of a long recording"), 25, "?language=ru")
	id, _ := out["job_id"].(string)
	if code != http.StatusAccepted || id == "" {
		p.st.t.Fatalf("stream = %d %v", code, out)
	}
	p.st.private = append(p.st.private, id, "sound of a long")
	return id
}

// The process is killed under every window, or just after every answer: before the window
// is stored, after that, or when the next one has begun. The text is exact, and no window
// that was stored is recognized again. One window never meets three kills, because after
// those the job is given up.
func TestKillAtEveryWindow(t *testing.T) {
	for _, when := range []string{"under a window", "after an answer"} {
		t.Run(when, func(t *testing.T) {
			st := newStage(t)
			var life atomic.Int64 // which process is alive
			kill := make(chan int64, 100)
			ww := newWindowedWorker(t, 700, func(_ string, times int) bool {
				if when == "under a window" && times == 1 {
					kill <- life.Load()
					return true
				}
				return false
			})
			ww.after = func(_ string, times int) {
				if when == "after an answer" && times == 1 {
					kill <- life.Load()
				}
			}
			p := st.startLong(ww)
			id := p.submitLong()
			kills := 0
			for ended := false; !ended; {
				select {
				case whose := <-kill:
					if whose != life.Load() {
						continue // meant for a process that is dead already
					}
					p.kill()
					kills++
					life.Add(1)
					p = st.startLong(ww)
				case <-time.After(20 * time.Millisecond):
					_, _, out := p.call(http.MethodGet, "/v1/jobs/"+id, "")
					ended = out["status"] == "done" || out["status"] == "failed"
				}
			}
			out := p.finished(id)
			if out["status"] != "done" || out["text"] != ww.text() {
				t.Fatalf("job = %v %v after %d kills, text right: %v", out["status"], out["error"], kills, out["text"] == ww.text())
			}
			ww.mu.Lock()
			defer ww.mu.Unlock()
			if len(ww.asked) != 8 || kills < 4 {
				t.Errorf("%d pieces, %d kills: %v", len(ww.asked), kills, ww.asked)
			}
			for piece, times := range ww.asked {
				if times > 3 { // two kills can meet one window
					t.Errorf("piece %s was asked for %d times", piece, times)
				}
			}
			st.within("the recording is gone", func() bool { return st.files("audio") == 0 })
			t.Logf("%d kills, calls per piece: %v", kills, ww.asked)
		})
	}
}

// The longest recording that is taken, with the default settings.
func TestLongestRecording(t *testing.T) {
	st := newStage(t)
	ww := newWindowedWorker(t, 9000, func(string, int) bool { return false })
	p := st.startLong(ww)
	started := time.Now()
	if out := p.finished(p.submitLong()); out["text"] != ww.text() || out["audio_duration_s"] != 9000.0 {
		t.Fatalf("job = %v %v, text right: %v", out["status"], out["error"], out["text"] == ww.text())
	}
	ww.mu.Lock()
	defer ww.mu.Unlock()
	if len(ww.asked) != 83 {
		t.Errorf("%d calls, want 82 windows and the measurement", len(ww.asked))
	}
	t.Logf("%d calls in %v: what the service itself adds to 2.5 hours", len(ww.asked), time.Since(started).Round(100*time.Millisecond))
}

func TestSigtermWaitsForOneWindow(t *testing.T) {
	st := newStage(t)
	atWork, release := make(chan string, 20), make(chan struct{})
	ww := newWindowedWorker(t, 700, func(piece string, _ int) bool {
		atWork <- piece
		if piece == "220" {
			<-release
		}
		return false
	})
	p := st.startLong(ww, "STT_DRAIN_TIMEOUT=10m")
	id := p.submitLong()
	for piece := range atWork {
		if piece == "220" {
			break
		}
	}
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	st.within("new recordings are refused", func() bool {
		code, _ := p.stream(strings.NewReader("x"), 1, "?correct=what") // 400 before the stop, never a job
		return code == http.StatusServiceUnavailable
	})
	close(release)
	select {
	case <-p.exited:
	case <-time.After(patience):
		t.Fatal("the process did not end by itself")
	}
	if n := len(atWork); n != 0 {
		t.Errorf("%d more calls during the stop", n)
	}
	if out := st.startLong(ww).finished(id); out["text"] != ww.text() {
		t.Errorf("after the start: %v %v", out["status"], out["error"])
	}
	ww.mu.Lock()
	defer ww.mu.Unlock()
	for piece, times := range ww.asked {
		if times != 1 {
			t.Errorf("piece %s was asked for %d times", piece, times)
		}
	}
}

type zeros struct{}

func (zeros) Read(p []byte) (int, error) { return len(p), nil }

// Four uploads at once: the memory of the whole process stays far below one of them.
func TestMemoryOfTheProcessDuringUploads(t *testing.T) {
	size := int64(100)
	if v, err := strconv.Atoi(os.Getenv("TEST_UPLOAD_MB")); err == nil {
		size = int64(v)
	}
	st := newStage(t)
	ww := newWindowedWorker(t, 100, func(string, int) bool { return true })
	p := st.startLong(ww, "STT_MAX_UPLOAD_MB=300")
	memory := func() int {
		out, err := exec.CommandContext(t.Context(), "ps", "-o", "rss=", "-p", strconv.Itoa(p.cmd.Process.Pid)).Output()
		kib, convErr := strconv.Atoi(strings.TrimSpace(string(out)))
		if err != nil || convErr != nil {
			t.Skip("ps does not show the memory here")
		}
		return kib >> 10
	}
	before, peak := memory(), 0
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			if code, out := p.stream(io.LimitReader(zeros{}, size<<20), size<<20, ""); code != http.StatusAccepted {
				t.Errorf("stream = %d %v", code, out)
			}
		})
	}
	stored := make(chan struct{})
	go func() { wg.Wait(); close(stored) }()
	for done := false; !done; {
		select {
		case <-stored:
			done = true
		case <-time.After(10 * time.Millisecond):
		}
		peak = max(peak, memory())
	}
	t.Logf("four uploads of %d MiB: %d MiB before, %d MiB at the peak", size, before, peak)
	if peak-before > 50 {
		t.Errorf("the process grew by %d MiB", peak-before)
	}
}

func TestMemoryStoreWritesNoStream(t *testing.T) {
	st := newStage(t)
	close(st.release)
	p := st.start("STT_STORE=memory")
	if out := p.finished(p.submitLong()); out["status"] != "done" {
		t.Fatalf("job = %v", out)
	}
	if entries, _ := os.ReadDir(st.home); len(entries) != 0 {
		t.Errorf("the service wrote %v", entries)
	}
}
