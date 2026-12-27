package api_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/selivanov-tech/go-stt/internal/api"
	"github.com/selivanov-tech/go-stt/internal/config"
	"github.com/selivanov-tech/go-stt/internal/engine"
	"github.com/selivanov-tech/go-stt/internal/job"
	"github.com/selivanov-tech/go-stt/internal/store"
)

// windowCall is one request to the windowed worker.
type windowCall struct {
	name         string // of the recording: the tests send it as the model
	measure      bool
	whole        bool
	offset, size float64
}

// windowWorker recognizes recordings that exist only as a length: word n is spoken at
// n*0.5 s and reads "wn", every twelfth ends a sentence. The time of a word differs a
// little from window to window, as with the real one.
type windowWorker struct {
	lengths map[string]float64
	before  func(c windowCall) (status int) // called when a request arrives; 0: go on
	folder  string                          // of the recordings; when set, a missing one is 404

	mu      sync.Mutex
	calls   []windowCall
	running map[windowCall]bool
	died    chan struct{} // closed when the worker dies
}

func newWindowWorker(lengths map[string]float64) *windowWorker {
	return &windowWorker{lengths: lengths, running: map[windowCall]bool{}, died: make(chan struct{})}
}

const wordEvery = 0.5

func spokenWord(n int) string {
	if n%12 == 11 {
		return fmt.Sprintf("w%d.", n)
	}
	return fmt.Sprintf("w%d", n)
}

func spokenText(length float64) string {
	var words []string
	for n := 0; float64(n)*wordEvery+0.4 <= length; n++ {
		words = append(words, spokenWord(n))
	}
	return strings.Join(words, " ")
}

// die breaks every connection, as a process that ends, and is back at once.
func (f *windowWorker) die() (running int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	close(f.died)
	f.died = make(chan struct{})
	return len(f.running)
}

func (f *windowWorker) seen(match func(windowCall) bool) (n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range f.calls {
		if match(c) {
			n++
		}
	}
	return n
}

func (f *windowWorker) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/health" {
		_, _ = io.WriteString(w, `{"status":"ok"}`)
		return
	}
	var req struct {
		Path     string   `json:"audio_path"`
		Model    string   `json:"model"`
		Offset   *float64 `json:"offset_s"`
		Duration *float64 `json:"duration_s"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	c := windowCall{name: req.Model, measure: r.URL.Path == "/length", whole: r.URL.Path != "/length" && req.Offset == nil}
	if c.measure {
		c.name = path.Base(req.Path) // the only thing that it knows
	}
	if req.Offset != nil {
		c.offset, c.size = *req.Offset, *req.Duration
	}
	f.mu.Lock()
	f.calls = append(f.calls, c)
	f.running[c] = true
	died := f.died
	f.mu.Unlock()
	leave := sync.OnceFunc(func() {
		f.mu.Lock()
		delete(f.running, c)
		f.mu.Unlock()
	})
	defer leave()
	status := 0
	done := make(chan int, 1)
	go func() {
		if f.before != nil {
			done <- f.before(c)
			return
		}
		done <- 0
	}()
	hangUp := func() {
		leave()
		if conn, _, err := w.(http.Hijacker).Hijack(); err == nil {
			_ = conn.Close()
		}
	}
	select {
	case status = <-done:
	case <-died:
		hangUp()
		return
	case <-r.Context().Done():
		return
	}
	select {
	case <-died:
		hangUp()
		return
	default:
	}
	if f.folder != "" {
		if _, err := os.Stat(filepath.Join(f.folder, path.Base(req.Path))); err != nil {
			status = http.StatusNotFound
		}
	}
	if status != 0 {
		w.WriteHeader(status)
		_, _ = io.WriteString(w, `{"detail":"a secret path /audio/x"}`)
		return
	}
	length := f.lengths[c.name]
	if c.measure {
		for _, l := range f.lengths { // one recording is enough for the tests that measure
			length = max(length, l)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"duration_s": length, "seek": true})
		return
	}
	if c.whole {
		c.size = length
	}
	end := min(c.offset+c.size, length)
	words := []map[string]any{}
	for n := 0; float64(n)*wordEvery+0.4 <= end; n++ {
		start := float64(n) * wordEvery
		if start < c.offset {
			continue
		}
		shift := float64((n*7+int(c.offset))%5-2) * 0.05
		words = append(words, map[string]any{"start": max(start+shift, c.offset), "end": min(start+0.4+shift, end), "text": spokenWord(n)})
	}
	out := map[string]any{"text": "not used", "engine": "tiny", "model": "m", "latency_ms": 5, "detected_language": "ru", "audio_duration_s": end - c.offset}
	if c.whole {
		out["text"] = spokenText(length)
	} else {
		out["offset_s"], out["duration_s"], out["words"], out["end_of_audio"] = c.offset, c.size, words, c.offset+c.size >= length
	}
	_ = json.NewEncoder(w).Encode(out)
}

func openShared(t *testing.T, path string) *store.Backend {
	t.Helper()
	b, err := store.OpenDir(path, store.WithWorkerPath("/audio"))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func longConfig() config.Config {
	return config.Config{Store: "dir", QueueWorkers: 4, QueueBuffer: 8, WorkerAudioDir: "/audio", MaxUploadMB: 300,
		WindowSeconds: 120, OverlapSeconds: 10, CorrectAPIKey: apiKey}
}

// upperLLM corrects by capital letters, so a test sees which part is corrected.
func upperLLM(calls *atomic.Int32, fail func(text string) bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var req struct {
			Messages []struct {
				Content string `json:"content"`
			} `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		text := strings.TrimSpace(strings.NewReplacer("<transcript>", "", "</transcript>", "").Replace(req.Messages[1].Content))
		if fail != nil && fail(text) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		llmAnswer(strings.ToUpper(text))(w, r)
	}
}

func submitLong(t *testing.T, base, name string, more ...string) string {
	t.Helper()
	code, _, out := upload(t, base, "?model="+name+strings.Join(more, ""), soundBytes)
	id, _ := out["job_id"].(string)
	if code != http.StatusAccepted {
		t.Fatalf("upload = %d %v", code, out)
	}
	return id
}

func TestLongRecordingGoesInWindows(t *testing.T) {
	f := newWindowWorker(map[string]float64{"long": 1000})
	var llm atomic.Int32
	var s *service
	var id string
	ready := make(chan struct{})
	var progress []float64
	f.before = func(c windowCall) int {
		<-ready
		if c.offset > 0 {
			out := getJob(t, s.URL, id)
			p, _ := out["progress"].(map[string]any)
			done, _ := p["done_s"].(float64)
			progress = append(progress, done)
			if p["total_s"] != 1000.0 || out["status"] != "running" || out["text"] != nil {
				t.Errorf("during window %v: %v", c.offset, out)
			}
		}
		return 0
	}
	path := t.TempDir() + "/data"
	llmURL := serve(t, func(w http.ResponseWriter, r *http.Request) {
		if n := len(filesIn(t, path+"/audio")); n != 0 {
			t.Errorf("%d recordings lie there during the correction", n)
		}
		upperLLM(&llm, nil)(w, r)
	})
	s = startOn(t, longConfig(), openShared(t, path), serve(t, f.ServeHTTP), llmURL)
	id = submitLong(t, s.URL, "long", "&correct=true&language=ru")
	close(ready)
	out := waitJob(t, s.URL, id)

	want := spokenText(1000)
	info, _ := out["correction"].(map[string]any)
	if out["status"] != "done" || out["text"] != want || out["corrected_text"] != strings.ToUpper(want) {
		t.Fatalf("status %v, text right: %v, corrected right: %v", out["status"], out["text"] == want, out["corrected_text"] == strings.ToUpper(want))
	}
	if info["status"] != "done" || info["parts_total"] != float64(llm.Load()) || llm.Load() < 2 || info["parts_failed"] != nil {
		t.Errorf("correction = %v after %d calls", info, llm.Load())
	}
	if out["audio_duration_s"] != 1000.0 || out["engine"] != "tiny" || out["detected_language"] != "ru" || out["latency_ms"] != 45.0 || out["progress"] != nil {
		t.Errorf("job = %v %v %v %v %v", out["audio_duration_s"], out["engine"], out["detected_language"], out["latency_ms"], out["progress"])
	}
	segments, _ := out["segments"].([]any)
	if len(segments) != 167 || segments[1].(map[string]any)["text"] != "w12 w13 w14 w15 w16 w17 w18 w19 w20 w21 w22 w23." {
		t.Errorf("%d segments, the second %v", len(segments), segments[1])
	}
	var offsets []float64
	for i, c := range f.calls {
		if c.measure != (i == 1) {
			t.Errorf("call %d = %+v; want the measurement second", i, c)
		}
		if !c.measure {
			offsets = append(offsets, c.offset)
		}
	}
	if want := []float64{0, 110, 220, 330, 440, 550, 660, 770, 880}; !slices.Equal(offsets, want) {
		t.Errorf("windows at %v, want %v", offsets, want)
	}
	if last := f.calls[len(f.calls)-1]; last.offset+last.size != 1000 {
		t.Errorf("the last window ends at %v, want the end of the recording", last.offset+last.size)
	}
	if want := []float64{120, 230, 340, 450, 560, 670, 780, 890}; !slices.Equal(progress, want) {
		t.Errorf("progress %v, want %v", progress, want)
	}
}

func TestShortRecordingIsOneCall(t *testing.T) {
	f := newWindowWorker(map[string]float64{"short": 100, "exact": 120})
	s := startOn(t, longConfig(), openShared(t, t.TempDir()+"/data"), serve(t, f.ServeHTTP), "http://127.0.0.1:1")
	for name, length := range f.lengths {
		if out := waitJob(t, s.URL, submitLong(t, s.URL, name)); out["text"] != spokenText(length) || out["progress"] != nil || out["audio_duration_s"] != length {
			t.Errorf("%s = %v", name, out)
		}
	}
	if len(f.calls) != 2 {
		t.Errorf("%d calls for two short recordings: %+v", len(f.calls), f.calls)
	}
}

// mortal is a store of a process that dies after a number of writes and deletions: nothing
// it does later reaches the disk.
type mortal struct {
	left atomic.Int64
	died chan struct{}
	once sync.Once
}

func (m *mortal) alive() bool { return m.left.Load() > 0 }

func (m *mortal) wrote() {
	if m.left.Add(-1) <= 0 {
		m.once.Do(func() { close(m.died) })
	}
}

var errDead = errors.New("the process is dead")

type mortalJobs struct {
	store.Jobs
	*mortal
}

func (m mortalJobs) Put(ctx context.Context, j job.Job) error {
	if !m.alive() {
		return errDead
	}
	err := m.Jobs.Put(ctx, j)
	m.wrote()
	return err
}

type mortalAudio struct {
	store.Audio
	*mortal
}

func (m mortalAudio) Delete(ctx context.Context, key string) error {
	if !m.alive() {
		return errDead
	}
	err := m.Audio.Delete(ctx, key)
	m.wrote()
	return err
}

// The process dies after every single state it writes: before and after each window, the
// measurement and each corrected part. Nothing is lost, and only the piece at work is done
// again.
func TestLongRecordingSurvivesDeathAtEveryPoint(t *testing.T) {
	const length = 700
	want := spokenText(length)
	corrected := strings.ToUpper(want)
	cfg := longConfig()
	cfg.CorrectParallel = 1
	ended := false
	points := 0
	for point := int64(1); !ended; point++ {
		points++
		f := newWindowWorker(map[string]float64{"long": length})
		var llm atomic.Int32
		workerURL, llmURL := serve(t, f.ServeHTTP), serve(t, upperLLM(&llm, nil))
		path := t.TempDir() + "/data"
		f.folder = path + "/audio"
		b := openShared(t, path)
		m := &mortal{died: make(chan struct{})}
		m.left.Store(point)
		b.Jobs, b.Audio = mortalJobs{b.Jobs, m}, mortalAudio{b.Audio, m}
		s := startOn(t, cfg, b, workerURL, llmURL)
		code, _, out := upload(t, s.URL, "?model=long&correct=true", soundBytes)
		if code != http.StatusAccepted {
			t.Fatalf("point %d: upload = %d %v", point, code, out)
		}
		id := out["job_id"].(string)
		over := make(chan struct{})
		go func() {
			defer close(over)
			for m.alive() {
				if j, err := b.Jobs.Get(context.Background(), id); err == nil && j.Status == job.StatusDone {
					return
				}
				time.Sleep(time.Millisecond)
			}
		}()
		select {
		case <-m.died:
		case <-over:
		}
		s.stop()
		ended = m.alive()

		s = startOn(t, cfg, openShared(t, path), workerURL, llmURL)
		got := waitJob(t, s.URL, id)
		if got["status"] != "done" || got["text"] != want || got["corrected_text"] != corrected {
			t.Fatalf("point %d: status %v %v, text right: %v, corrected right: %v", point, got["status"], got["error"], got["text"] == want, got["corrected_text"] == corrected)
		}
		perWindow := map[windowCall]int{}
		for _, c := range f.calls {
			perWindow[c]++
		}
		again := 0
		for c, n := range perWindow {
			if n > 2 {
				t.Errorf("point %d: window %v was recognized %d times", point, c.offset, n)
			}
			again += n - 1
		}
		parts := got["correction"].(map[string]any)["parts_total"].(float64)
		if again > 1 || float64(llm.Load()) > parts+1 || len(perWindow) != 8 {
			t.Errorf("point %d: %d windows done again, %d calls for %v parts, %d different calls", point, again, llm.Load(), parts, len(perWindow))
		}
		eventually(t, "no recording is left", func() bool { return len(filesIn(t, path+"/audio")) == 0 })
		s.stop()
	}
	if points < 15 {
		t.Errorf("only %d points of death", points)
	}
	t.Logf("%d points of death", points)
}

// The process dies under the third part of the correction: the first two are not sent to
// the model again.
func TestCorrectedPartsSurviveDeath(t *testing.T) {
	path := t.TempDir() + "/data"
	f := newWindowWorker(map[string]float64{"long": 1500})
	worker := serve(t, f.ServeHTTP)
	b := openShared(t, path)
	m := &mortal{died: make(chan struct{})}
	m.left.Store(1 << 30)
	b.Jobs, b.Audio = mortalJobs{b.Jobs, m}, mortalAudio{b.Audio, m}
	var calls atomic.Int32
	upper := upperLLM(&calls, nil)
	third := make(chan struct{})
	llm := serve(t, func(w http.ResponseWriter, r *http.Request) {
		if calls.Load() == 2 {
			calls.Add(1)
			m.left.Store(0)
			close(third)
			_, _ = io.Copy(io.Discard, r.Body)
			<-r.Context().Done()
			return
		}
		upper(w, r)
	})
	cfg := longConfig()
	cfg.CorrectParallel = 1
	s := startOn(t, cfg, b, worker, llm)
	id := submitLong(t, s.URL, "long", "&correct=true")
	<-third
	s.stop()
	windows := len(f.calls)
	s = startOn(t, cfg, openShared(t, path), worker, llm)
	out := waitJob(t, s.URL, id)
	info, _ := out["correction"].(map[string]any)
	parts, _ := info["parts_total"].(float64)
	if out["corrected_text"] != strings.ToUpper(spokenText(1500)) || info["status"] != "done" || parts < 4 {
		t.Fatalf("correction = %v", info)
	}
	if float64(calls.Load()) != parts+1 || len(f.calls) != windows {
		t.Errorf("%d calls for %v parts, %d windows again; want one call and no window repeated", calls.Load(), parts, len(f.calls)-windows)
	}
}

// One recording kills the worker each time. Its neighbours lose their window once and are
// done; it is given up.
func TestCulpritDoesNotTakeTheOthersAlong(t *testing.T) {
	api.SetPatience(t, time.Minute, 10*time.Millisecond)
	f := newWindowWorker(map[string]float64{"bad": 600, "a": 600, "b": 600, "c": 600})
	var mu sync.Mutex
	var beside []int
	f.before = func(c windowCall) int {
		if c.name == "bad" && c.offset == 220 {
			time.Sleep(20 * time.Millisecond) // the others are at work
			mu.Lock()
			beside = append(beside, f.die()-1)
			mu.Unlock()
			time.Sleep(time.Second) // the answer never comes
		} else if !c.measure {
			time.Sleep(10 * time.Millisecond)
		}
		return 0
	}
	cfg := longConfig()
	cfg.LongWindows = 4
	path := t.TempDir() + "/data"
	s := startOn(t, cfg, openShared(t, path), serve(t, f.ServeHTTP), "http://127.0.0.1:1")
	ids := map[string]string{}
	for name := range f.lengths {
		ids[name] = submitLong(t, s.URL, name)
	}
	for name, id := range ids {
		out := waitJob(t, s.URL, id)
		if name == "bad" {
			if msg, _ := out["error"].(string); out["status"] != "failed" || out["error_code"] != "gave_up" || !strings.Contains(msg, "gave up after 3 attempts") || out["text"] != nil {
				t.Errorf("the culprit = %v", out)
			}
			continue
		}
		if out["status"] != "done" || out["text"] != spokenText(600) {
			t.Errorf("%s = %v %v, text right: %v", name, out["status"], out["error"], out["text"] == spokenText(600))
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(beside) != 3 || beside[1] != 0 || beside[2] != 0 {
		t.Errorf("others beside the culprit at each death: %v, want three deaths and nobody at the last two", beside)
	}
	for _, name := range []string{"a", "b", "c"} {
		if n := f.seen(func(c windowCall) bool { return c.name == name }); n > 7 {
			t.Errorf("%s took %d windows, want 6 and one again", name, n)
		}
	}
	eventually(t, "no recording is left", func() bool { return len(filesIn(t, path+"/audio")) == 0 })
}

func TestWindowFailures(t *testing.T) {
	api.SetPatience(t, 50*time.Millisecond, 5*time.Millisecond)
	always := func(status int) func(int) int { return func(int) int { return status } }
	once := func(status int) func(int) int {
		return func(n int) int {
			if n == 1 {
				return status
			}
			return 0
		}
	}
	cases := []struct {
		name   string
		at330  func(n int) int // the answer to the n-th call for the window at 330 s
		status string
		code   string
		calls  int
	}{
		{"unreadable", always(400), "failed", "unreadable_audio", 1},
		{"too long for the worker", always(413), "failed", "too_long", 1},
		{"bad request", always(422), "failed", "engine_error", 1},
		{"no windows in the middle", always(501), "failed", "engine_error", 1},
		{"one error", once(500), "done", "", 2},
		{"no file once", once(404), "done", "", 2},
		{"errors", always(500), "failed", "gave_up", 3},
		{"no file", always(404), "failed", "gave_up", 3},
		{"other folder", always(403), "failed", "gave_up", 3},
		{"after the end", always(416), "failed", "gave_up", 3},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newWindowWorker(map[string]float64{"long": 600})
			n := 0
			f.before = func(c windowCall) int {
				if c.offset != 330 {
					return 0
				}
				n++
				return tc.at330(n)
			}
			path := t.TempDir() + "/data"
			s := startOn(t, longConfig(), openShared(t, path), serve(t, f.ServeHTTP), "http://127.0.0.1:1")
			out := waitJob(t, s.URL, submitLong(t, s.URL, "long"))
			code, _ := out["error_code"].(string)
			if out["status"] != tc.status || code != tc.code || n != tc.calls {
				t.Errorf("job = %v after %d calls, want %s %s after %d", out, n, tc.status, tc.code, tc.calls)
			}
			if tc.status == "failed" {
				if out["text"] != nil || strings.Contains(fmt.Sprint(out), "secret path") {
					t.Errorf("a failed job shows %v", out)
				}
			} else if out["text"] != spokenText(600) {
				t.Error("the text is not whole")
			}
			if tc.code == "too_long" && out["limit_s"] != 9000.0 {
				t.Errorf("limit_s = %v", out["limit_s"])
			}
			eventually(t, "no recording is left", func() bool { return len(filesIn(t, path+"/audio")) == 0 })
		})
	}
}

func TestRecordingOverTheLimit(t *testing.T) {
	cfg := longConfig()
	cfg.MaxJobSeconds = 1000
	for length, want := range map[float64]string{1000: "done", 1000.5: "failed"} {
		f := newWindowWorker(map[string]float64{"long": length})
		s := startOn(t, cfg, openShared(t, t.TempDir()+"/data"), serve(t, f.ServeHTTP), "http://127.0.0.1:1")
		out := waitJob(t, s.URL, submitLong(t, s.URL, "long"))
		if out["status"] != want {
			t.Fatalf("%v s = %v %v, want %s", length, out["status"], out["error"], want)
		}
		if want == "done" {
			if out["text"] != spokenText(length) || len(f.calls) != 10 {
				t.Errorf("%d calls, text right: %v", len(f.calls), out["text"] == spokenText(length))
			}
			continue
		}
		if out["error_code"] != "too_long" || out["limit_s"] != 1000.0 || len(f.calls) != 2 {
			t.Errorf("job = %v after %d calls, want too_long after a window and the measurement", out, len(f.calls))
		}
	}
}

// The text of a recording must never have a hole, and a worker that recognizes something
// else than it was asked must not go unseen.
func TestStrangeAnswersOfTheWorker(t *testing.T) {
	api.SetPatience(t, 50*time.Millisecond, 5*time.Millisecond)
	answer := func(c map[string]any, more string) string {
		return fmt.Sprintf(`{"text":"secret","engine":"tiny","offset_s":%v,"duration_s":%v,"words":[]%s}`, c["offset_s"], c["duration_s"], more)
	}
	for name, tc := range map[string]struct {
		window func(c map[string]any) string
		code   string
	}{
		"ends too early": {func(c map[string]any) string {
			if c["offset_s"] == 0.0 {
				return answer(c, `,"audio_duration_s":120,"end_of_audio":false`)
			}
			return answer(c, `,"audio_duration_s":60,"end_of_audio":true`)
		}, "gave_up"},
		"no step forward": {func(c map[string]any) string {
			if c["offset_s"] == 0.0 {
				return answer(c, `,"audio_duration_s":120,"end_of_audio":false`)
			}
			return answer(c, `,"audio_duration_s":5,"end_of_audio":false`)
		}, "gave_up"},
		"an old worker": {func(map[string]any) string { return `{"text":"secret","engine":"tiny"}` }, "engine_error"},
	} {
		t.Run(name, func(t *testing.T) {
			worker := serve(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/length" {
					_, _ = io.WriteString(w, `{"duration_s":600,"seek":true}`)
					return
				}
				var req map[string]any
				_ = json.NewDecoder(r.Body).Decode(&req)
				_, _ = io.WriteString(w, tc.window(req))
			})
			s := startOn(t, longConfig(), openShared(t, t.TempDir()+"/data"), worker, worker)
			out := waitJob(t, s.URL, submitLong(t, s.URL, "long"))
			if out["status"] != "failed" || out["error_code"] != tc.code || strings.Contains(fmt.Sprint(out), "secret") {
				t.Errorf("job = %v, want failed %s", out, tc.code)
			}
		})
	}
}

func TestHangingWindowIsTriedAgain(t *testing.T) {
	api.SetPatience(t, 50*time.Millisecond, 5*time.Millisecond)
	f := newWindowWorker(map[string]float64{"long": 300})
	hung := make(chan struct{})
	t.Cleanup(func() { close(hung) })
	var n atomic.Int32
	f.before = func(c windowCall) int {
		if c.offset == 110 {
			if n.Add(1) == 1 {
				<-hung
			}
		}
		return 0
	}
	cfg := longConfig()
	cfg.WindowTimeout = time.Second
	s := startOn(t, cfg, openShared(t, t.TempDir()+"/data"), serve(t, f.ServeHTTP), "http://127.0.0.1:1")
	if out := waitJob(t, s.URL, submitLong(t, s.URL, "long")); out["text"] != spokenText(300) || n.Load() != 2 {
		t.Errorf("job = %v after %d calls", out, n.Load())
	}
}

func TestEngineWithoutWindowsGetsTheWholeRecording(t *testing.T) {
	f := newWindowWorker(map[string]float64{"long": 600})
	f.before = func(c windowCall) int {
		if !c.whole {
			return http.StatusNotImplemented
		}
		return 0
	}
	s := startOn(t, longConfig(), openShared(t, t.TempDir()+"/data"), serve(t, f.ServeHTTP), "http://127.0.0.1:1")
	if out := waitJob(t, s.URL, submitLong(t, s.URL, "long")); out["text"] != spokenText(600) || len(f.calls) != 2 {
		t.Errorf("job = %v after %d calls, want the text after two", out, len(f.calls))
	}
}

// Four long recordings take three slots; a short one does not wait for any of them.
func TestShortDoesNotWaitForLong(t *testing.T) {
	lengths := map[string]float64{"a": 600, "b": 600, "c": 600, "d": 600, "short": 30}
	f := newWindowWorker(lengths)
	release := make(chan struct{})
	free := sync.OnceFunc(func() { close(release) })
	defer free()
	f.before = func(c windowCall) int {
		if c.offset > 0 {
			<-release
		}
		return 0
	}
	s := startOn(t, longConfig(), openShared(t, t.TempDir()+"/data"), serve(t, f.ServeHTTP), "http://127.0.0.1:1")
	var ids []string
	for _, name := range []string{"a", "b", "c", "d"} {
		ids = append(ids, submitLong(t, s.URL, name))
	}
	atWork := func() (n int) {
		f.mu.Lock()
		defer f.mu.Unlock()
		for c := range f.running {
			if c.offset > 0 {
				n++
			}
		}
		return n
	}
	eventually(t, "three long windows run", func() bool { return atWork() == 3 })
	for range 3 {
		if out := waitJob(t, s.URL, submitLong(t, s.URL, "short")); out["text"] != spokenText(30) {
			t.Fatalf("short = %v", out)
		}
		if code, _, _ := post(t, s.URL+"/v1/transcribe", `{"audio_base64":"x","model":"short"}`); code != http.StatusOK {
			t.Fatalf("sync = %d", code)
		}
	}
	if n := atWork(); n != 3 {
		t.Errorf("%d long windows run at once, want 3", n)
	}
	free()
	for _, id := range ids {
		if out := waitJob(t, s.URL, id); out["text"] != spokenText(600) {
			t.Errorf("a long one = %v %v", out["status"], out["error"])
		}
	}
}

// A clean stop waits for the window at work and starts no other one.
func TestCleanStopWaitsForOneWindow(t *testing.T) {
	f := newWindowWorker(map[string]float64{"long": 600})
	atWork, release := make(chan struct{}, 10), make(chan struct{})
	f.before = func(c windowCall) int {
		if c.offset == 220 {
			atWork <- struct{}{}
			<-release
		}
		return 0
	}
	path := t.TempDir() + "/data"
	worker := serve(t, f.ServeHTTP)
	s := startOn(t, longConfig(), openShared(t, path), worker, "http://127.0.0.1:1")
	id := submitLong(t, s.URL, "long")
	<-atWork
	stopped := drainOf(t, s, 10*patience)
	if out := getJob(t, s.URL, id); out["status"] != "running" || out["progress"] == nil {
		t.Errorf("during the stop = %v", out)
	}
	close(release)
	<-stopped
	if n := len(f.calls); n != 4 { // 0, the measurement, 110, 220
		t.Errorf("%d calls before the end of the stop, want 4", n)
	}
	j := recordOf(t, s.backend, id)
	if j.Windows == nil || j.Windows.DoneS != 340 || j.Attempts != 0 {
		t.Errorf("stored: %+v, %d attempts; want 340 s done", j.Windows, j.Attempts)
	}
	s.stop()
	s = startOn(t, longConfig(), openShared(t, path), worker, "http://127.0.0.1:1")
	if out := waitJob(t, s.URL, id); out["text"] != spokenText(600) || len(f.calls) != 7 {
		t.Errorf("after the start = %v %v with %d calls, want 7", out["status"], out["error"], len(f.calls))
	}
}

// Releases that stop the worker under a window are not the fault of the recording.
func TestStopsDoNotUseUpTheAttempts(t *testing.T) {
	f := newWindowWorker(map[string]float64{"long": 300})
	atWork := make(chan struct{}, 10)
	var calm atomic.Bool
	f.before = func(c windowCall) int {
		if c.offset == 110 && !calm.Load() {
			atWork <- struct{}{}
			time.Sleep(patience)
		}
		return 0
	}
	path := t.TempDir() + "/data"
	worker := serve(t, f.ServeHTTP)
	s := startOn(t, longConfig(), openShared(t, path), worker, "http://127.0.0.1:1")
	id := submitLong(t, s.URL, "long")
	for i := range 4 {
		<-atWork
		stopped := drainOf(t, s, 10*patience)
		f.die()
		<-stopped
		if j := recordOf(t, s.backend, id); j.Attempts != 0 || j.Suspect {
			t.Fatalf("stop %d: %d attempts, suspect %v", i, j.Attempts, j.Suspect)
		}
		s.stop()
		if i == 3 {
			calm.Store(true)
		}
		s = startOn(t, longConfig(), openShared(t, path), worker, "http://127.0.0.1:1")
	}
	if out := waitJob(t, s.URL, id); out["text"] != spokenText(300) {
		t.Errorf("job = %v", out)
	}
}

func TestPartThatFailsMakesTheCorrectionPartial(t *testing.T) {
	f := newWindowWorker(map[string]float64{"long": 1500})
	var calls atomic.Int32
	llm := serve(t, upperLLM(&calls, func(text string) bool { return strings.HasPrefix(text, "w0 ") }))
	s := startOn(t, longConfig(), openShared(t, t.TempDir()+"/data"), serve(t, f.ServeHTTP), llm)
	out := waitJob(t, s.URL, submitLong(t, s.URL, "long", "&correct=true"))
	info, _ := out["correction"].(map[string]any)
	fixed, _ := out["corrected_text"].(string)
	if out["text"] != spokenText(1500) || info["status"] != "partial" || info["parts_failed"] != 1.0 || info["parts_total"] != float64(calls.Load()) {
		t.Fatalf("correction = %v after %d calls", info, calls.Load())
	}
	if !strings.HasPrefix(fixed, "w0 w1 ") || !strings.HasSuffix(fixed, "W2998 W2999.") || !strings.EqualFold(fixed, spokenText(1500)) {
		t.Errorf("corrected text %.30q … %.30q", fixed, fixed[max(0, len(fixed)-30):])
	}

	// Without the LLM the text arrives all the same.
	down := startOn(t, longConfig(), openShared(t, t.TempDir()+"/data"), serve(t, newWindowWorker(f.lengths).ServeHTTP), serve(t, upperLLM(&calls, func(string) bool { return true })))
	out = waitJob(t, down.URL, submitLong(t, down.URL, "long", "&correct=true"))
	info, _ = out["correction"].(map[string]any)
	if out["status"] != "done" || out["text"] != spokenText(1500) || info["status"] != "failed" || out["corrected_text"] != nil {
		t.Errorf("with the LLM down: %v, %v", out["status"], info)
	}
}

// A correction under which the service keeps dying is left out; the text is not lost.
func TestCorrectionThatKillsTheServiceIsLeftOut(t *testing.T) {
	path := t.TempDir() + "/data"
	f := newWindowWorker(map[string]float64{"long": 300})
	worker := serve(t, f.ServeHTTP)
	var calls atomic.Int32
	llm := serve(t, upperLLM(&calls, nil))
	b := openShared(t, path)
	words := []engine.Word{{Start: 0, End: 1, Text: "one"}, {Start: 1, End: 2, Text: "two"}}
	for id, attempts := range map[string]int{"died2times": 2, "died3times": 3} {
		if err := b.Jobs.Put(t.Context(), job.Job{ID: id, Status: job.StatusRunning, Attempts: attempts, Params: job.Params{Engine: "mock", Correct: true},
			Windows: &job.Windows{Complete: true, Count: 1, DoneS: 2, Words: words}}); err != nil {
			t.Fatal(err)
		}
	}
	_ = b.Close()
	s := startOn(t, longConfig(), openShared(t, path), worker, llm)
	for id, want := range map[string]string{"died2times": "done", "died3times": "failed"} {
		out := waitJob(t, s.URL, id)
		if info, _ := out["correction"].(map[string]any); out["status"] != "done" || out["text"] != "one two" || info["status"] != want {
			t.Errorf("%s = %v, want the text and a correction that is %s", id, out, want)
		}
	}
	if calls.Load() != 1 || len(f.calls) != 0 {
		t.Errorf("%d corrections and %d windows, want 1 and none", calls.Load(), len(f.calls))
	}
}

// The disk is full when a window is done: its work waits for room.
func TestFinishedWindowWaitsForTheDisk(t *testing.T) {
	api.SetPatience(t, time.Minute, 2*time.Millisecond)
	f := newWindowWorker(map[string]float64{"long": 300})
	b := openShared(t, t.TempDir()+"/data")
	var refused atomic.Int32
	b.Jobs = failingJobs{b.Jobs, func(j job.Job) bool {
		return j.Windows != nil && j.Windows.Count == 2 && j.Attempts == 0 && refused.Add(1) <= 12
	}}
	s := startOn(t, longConfig(), b, serve(t, f.ServeHTTP), "http://127.0.0.1:1")
	if out := waitJob(t, s.URL, submitLong(t, s.URL, "long")); out["text"] != spokenText(300) || len(f.calls) != 4 || refused.Load() < 12 {
		t.Errorf("job = %v after %d calls and %d refused writes", out["status"], len(f.calls), refused.Load())
	}
}

func TestLongJobShowsOnlyKnownFields(t *testing.T) {
	f := newWindowWorker(map[string]float64{"long": 300})
	var s *service
	var id string
	ready := make(chan struct{})
	f.before = func(c windowCall) int {
		<-ready
		if c.offset > 0 {
			if got := slices.Sorted(maps.Keys(getJob(t, s.URL, id))); !slices.Equal(got, []string{"engine", "job_id", "progress", "status"}) {
				t.Errorf("a running job has the fields %v", got)
			}
		}
		return 0
	}
	s = startOn(t, longConfig(), openShared(t, t.TempDir()+"/data"), serve(t, f.ServeHTTP), "http://127.0.0.1:1")
	id = submitLong(t, s.URL, "long")
	close(ready)
	waitJob(t, s.URL, id)
}

func TestLogsOfALongRecordingHoldNoWords(t *testing.T) {
	logs := captureLogs(t)
	api.SetPatience(t, time.Minute, 5*time.Millisecond)
	f := newWindowWorker(map[string]float64{"long": 1000})
	failed := false
	f.before = func(c windowCall) int {
		if c.offset == 220 && !failed {
			failed = true
			return http.StatusInternalServerError
		}
		return 0
	}
	var calls atomic.Int32
	s := startOn(t, longConfig(), openShared(t, t.TempDir()+"/data"), serve(t, f.ServeHTTP), serve(t, upperLLM(&calls, nil)))
	id := submitLong(t, s.URL, "long", "&correct=true")
	waitJob(t, s.URL, id)
	got := logs()
	for _, want := range []string{"window=3", "step=measure", "reason=worker_500", "attempt=2", "done_s=230 total_s=1000", "windows=9 state=done", "correction=done", "parts=4"} {
		if !strings.Contains(got, want) {
			t.Errorf("the log has no %q", want)
		}
	}
	for _, private := range []string{"w12", "W12", "secret", "/audio", id, apiKey} {
		if strings.Contains(got, private) {
			t.Errorf("the log holds %q", private)
		}
	}
	if t.Failed() {
		t.Logf("log:\n%s", got)
	}
}

// Four uploads at once stay out of memory. The numbers are far below the size of one.
func TestUploadsStayOutOfMemory(t *testing.T) {
	const size, uploads = 64 << 20, 4
	worker, _ := stuckWorker(t)
	cfg := config.Config{Store: "dir", QueueWorkers: 1, QueueBuffer: 8, MaxUploadMB: 64, WorkerAudioDir: "/audio"}
	s := startOn(t, cfg, openShared(t, t.TempDir()+"/data"), worker, worker)
	end := make(chan struct{})
	peak := make(chan uint64)
	// The heap may grow by a share of what other tests left there: make the share small.
	defer debug.SetGCPercent(debug.SetGCPercent(5))
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	go func() {
		var most uint64
		for {
			var m runtime.MemStats
			runtime.ReadMemStats(&m)
			most = max(most, m.HeapAlloc)
			select {
			case <-end:
				peak <- most
				return
			case <-time.After(2 * time.Millisecond):
			}
		}
	}()
	var wg sync.WaitGroup
	for range uploads {
		wg.Go(func() {
			req, _ := http.NewRequest(http.MethodPost, s.URL+"/v1/jobs", io.LimitReader(endless{}, size))
			req.ContentLength = size
			if code, _, out := send(t, req, "Content-Type: audio/ogg"); code != http.StatusAccepted {
				t.Errorf("upload = %d %v", code, out)
			}
		})
	}
	wg.Wait()
	close(end)
	grown := int64(<-peak) - int64(before.HeapAlloc)
	t.Logf("%d KiB of heap for %d uploads of %d MiB", grown>>10, uploads, size>>20)
	if grown > size/2 {
		t.Errorf("%d MiB of heap for %d uploads of %d MiB", grown>>20, uploads, size>>20)
	}
}

type endless struct{}

func (endless) Read(p []byte) (int, error) { return len(p), nil }
