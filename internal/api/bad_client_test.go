package api_test

import (
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/selivanov-tech/go-stt/internal/api"
	"github.com/selivanov-tech/go-stt/internal/config"
)

const validBody = `{"audio_base64":"` + audioB64 + `"}`

// rawPost sends a request over a bare connection and leaves the rest to the test.
func rawPost(t *testing.T, ts, path, body string, contentLength int) net.Conn {
	t.Helper()
	conn, err := net.Dial("tcp", strings.TrimPrefix(ts, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if _, err := fmt.Fprintf(conn, "POST %s HTTP/1.1\r\nHost: test\r\nContent-Length: %d\r\n\r\n%s", path, contentLength, body); err != nil {
		t.Fatal(err)
	}
	return conn
}

// untilServed waits until both routes accept a request again.
func untilServed(t *testing.T, base string) {
	t.Helper()
	for deadline := time.Now().Add(patience); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if code, _, _ := post(t, base+"/v1/transcribe", validBody); code != http.StatusOK {
			continue
		}
		if code, _, out := post(t, base+"/v1/jobs", validBody); code == http.StatusAccepted {
			waitJob(t, base, out["job_id"])
			return
		}
	}
	t.Fatalf("a bad client still holds the only place after %v", patience)
}

// startInMemory is startServer with a view of the requests at work.
func startInMemory(t *testing.T, cfg config.Config, worker http.HandlerFunc) *service {
	t.Helper()
	return startOn(t, cfg, backendOf(t, "memory", ""), serve(t, worker), serve(t, llmAnswer(fixedText)))
}

func TestUnfinishedBodyFreesThePlace(t *testing.T) {
	api.SetTimeouts(t, 300*time.Millisecond, time.Minute)
	ts := startInMemory(t, config.Config{QueueWorkers: 1}, recognize(strings.Repeat("word ", 1000)))
	for _, path := range routes {
		before := ts.bodies.Load()
		conn := rawPost(t, ts.URL, path, validBody, len(validBody)+10)
		eventually(t, "the bad client has the place", func() bool { return ts.bodies.Load() > before })
		untilServed(t, ts.URL)

		_ = conn.SetReadDeadline(time.Now().Add(patience))
		answer, err := io.ReadAll(conn)
		if err != nil || !strings.HasPrefix(string(answer), "HTTP/1.1 400 ") {
			t.Errorf("%s: answer %.40q, %v; want 400 and a closed connection", path, answer, err)
		}
	}
}

const bigAnswer = 20 << 20 // far more than the socket buffers hold

// bigFirst recognizes a huge text for the first request and a short one after it.
// The channel closes when the first request has arrived.
func bigFirst() (http.HandlerFunc, <-chan struct{}) {
	var once sync.Once
	arrived := make(chan struct{})
	return func(w http.ResponseWriter, r *http.Request) {
		text := rawText
		once.Do(func() {
			text = strings.Repeat("x", bigAnswer)
			close(arrived)
		})
		recognize(text)(w, r)
	}, arrived
}

func TestUnreadAnswerFreesThePlace(t *testing.T) {
	// The write deadline is far beyond untilServed: only leaving before the answer can free the place.
	api.SetTimeouts(t, time.Minute, 10*patience)
	worker, arrived := bigFirst()
	ts := startServer(t, config.Config{QueueWorkers: 1}, worker, llmAnswer(fixedText))
	conn := rawPost(t, ts.URL, "/v1/transcribe", validBody, len(validBody))
	<-arrived
	untilServed(t, ts.URL)
	_ = conn.Close()
}

func TestUnreadAnswerIsCutOff(t *testing.T) {
	api.SetTimeouts(t, time.Minute, time.Second)
	worker, arrived := bigFirst()
	ts := startInMemory(t, config.Config{QueueWorkers: 1}, worker)
	conn := rawPost(t, ts.URL, "/v1/transcribe", validBody, len(validBody))
	<-arrived
	untilServed(t, ts.URL)
	// Reading before that would let the answer through.
	eventually(t, "the server gives up on the answer", func() bool { return ts.active.Load() == 0 })
	_ = conn.SetReadDeadline(time.Now().Add(patience))
	if n, err := io.Copy(io.Discard, conn); n >= bigAnswer || isTimeout(err) {
		t.Errorf("read %d bytes, %v; want the server to give up and close", n, err)
	}
}

func isTimeout(err error) bool {
	ne, ok := err.(net.Error)
	return ok && ne.Timeout()
}

// The job store keeps the engine name of every job, so an unbounded one fills memory.
func TestLongFieldsAreRefused(t *testing.T) {
	workerCalls := make(chan struct{}, 10)
	ts := startServer(t, config.Config{QueueWorkers: 1}, func(w http.ResponseWriter, r *http.Request) {
		workerCalls <- struct{}{}
		recognize(rawText)(w, r)
	}, llmAnswer(fixedText))
	for _, field := range []string{"engine", "model", "language"} {
		for _, route := range routes {
			body := func(n int) string {
				value := strings.Repeat("x", n)
				if field == "engine" {
					value = "python:" + value[len("python:"):]
				}
				return fmt.Sprintf(`{"audio_base64":%q,%q:%q}`, audioB64, field, value)
			}
			code, _, out := post(t, ts.URL+route, body(1025))
			if msg, _ := out["error"].(string); code != http.StatusBadRequest || !strings.Contains(msg, field) || out["job_id"] != nil {
				t.Errorf("%s %s of 1025 bytes = %d %v, want 400 that names the field", route, field, code, out)
			}
			if len(workerCalls) != 0 {
				t.Errorf("%s %s of 1025 bytes reached the worker", route, field)
			}
			result(t, ts.URL, route, body(1024))
			<-workerCalls
		}
	}
}

// A job record holds the address of the audio, and escaping makes it several times longer.
func TestLongAudioAddressIsRefusedBeforeAnythingIsStored(t *testing.T) {
	var workerCalls atomic.Int32
	worker := serve(t, func(w http.ResponseWriter, r *http.Request) {
		workerCalls.Add(1)
		recognize(rawText)(w, r)
	})
	path := t.TempDir() + "/data"
	s := startOn(t, dirConfig(), openData(t, path), worker, worker)
	files := func() (out []string) {
		err := filepath.WalkDir(path, func(name string, _ fs.DirEntry, err error) error {
			out = append(out, name)
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	empty := files()
	fields := map[string]int{"audio_url": 2048, "audio_path": 4096}
	// Characters count, not bytes. The audio beside the address would be stored first.
	body := func(field string, n int) string {
		return fmt.Sprintf(`{"audio_base64":%q,%q:%q}`, audioB64, field, strings.Repeat("щ", n))
	}
	for field, limit := range fields {
		for _, route := range routes {
			code, _, out := post(t, s.URL+route, body(field, limit+1))
			msg, _ := out["error"].(string)
			t.Logf("%s, %s of %d characters: %d %q", route, field, limit+1, code, msg)
			if code != http.StatusBadRequest || msg != fmt.Sprintf("%s is longer than %d characters", field, limit) || out["job_id"] != nil {
				t.Errorf("%s, %s of %d characters = %d, want 400 that names the field and the limit", route, field, limit+1, code)
			}
		}
	}
	if left := files(); !slices.Equal(left, empty) || workerCalls.Load() != 0 {
		t.Errorf("%d calls of the worker, files %v; want none and %v", workerCalls.Load(), left, empty)
	}
	for field, limit := range fields {
		for _, route := range routes {
			result(t, s.URL, route, body(field, limit))
		}
	}
}

func TestErrorDoesNotRepeatLongFields(t *testing.T) {
	const limit = 4 << 10
	long := strings.Repeat("9", 1<<20)
	ts := startServer(t, config.Config{QueueWorkers: 1}, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.Copy(w, r.Body) // a worker error that repeats the request
	}, llmAnswer(fixedText))
	longAudio := `{"audio_base64":"` + long + `"}` // the only field without a limit of its own
	for name, body := range map[string]string{"worker error": longAudio, "bad type": `{"language":` + long + `}`} {
		_, _, out := post(t, ts.URL+"/v1/transcribe", body)
		if msg, _ := out["error"].(string); msg == "" || len(msg) > limit {
			t.Errorf("%s: the error has %d bytes, want 1 to %d", name, len(msg), limit)
		}
	}
	_, _, submitted := post(t, ts.URL+"/v1/jobs", longAudio)
	if msg, _ := waitJob(t, ts.URL, submitted["job_id"])["error"].(string); msg == "" || len(msg) > limit {
		t.Errorf("job: the error has %d bytes, want 1 to %d", len(msg), limit)
	}
}
