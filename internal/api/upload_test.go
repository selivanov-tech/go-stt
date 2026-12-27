package api_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/selivanov-tech/go-stt/internal/api"
	"github.com/selivanov-tech/go-stt/internal/config"
	"github.com/selivanov-tech/go-stt/internal/job"
	"github.com/selivanov-tech/go-stt/internal/store"
)

const (
	soundBytes = "\x00\xffnot text, not json {"
	oneKey     = "key-0123456789abcdef"
)

// upload sends a recording as a stream. headers are "Name: value".
func upload(t *testing.T, base, query, sound string, headers ...string) (int, http.Header, map[string]any) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, base+"/v1/jobs"+query, strings.NewReader(sound))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "audio/ogg")
	return send(t, req, headers...)
}

func send(t *testing.T, req *http.Request, headers ...string) (int, http.Header, map[string]any) {
	t.Helper()
	for _, h := range headers {
		name, value, _ := strings.Cut(h, ": ")
		req.Header.Set(name, value)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Errorf("%s: %v", req.Method, err)
		return 0, nil, nil
	}
	defer func() { _ = resp.Body.Close() }()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	_, _ = io.Copy(io.Discard, resp.Body) // or the connection is not used again
	return resp.StatusCode, resp.Header, out
}

func find(t *testing.T, base string, headers ...string) (int, map[string]any) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, base+"/v1/jobs", nil)
	if err != nil {
		t.Fatal(err)
	}
	code, _, out := send(t, req, headers...)
	return code, out
}

func TestStreamBecomesAJob(t *testing.T) {
	for _, kind := range []string{"dir", "memory"} {
		for _, contentType := range []string{"audio/ogg", "video/mp4", "application/ogg", "application/octet-stream", "audio/mpeg; x=y"} {
			t.Run(kind+" "+contentType, func(t *testing.T) {
				got := make(chan map[string]any, 1)
				worker := serve(t, func(w http.ResponseWriter, r *http.Request) {
					var req map[string]any
					_ = json.NewDecoder(r.Body).Decode(&req)
					got <- req
					recognize(rawText)(w, r)
				})
				cfg := dirConfig()
				cfg.Store = kind
				s := startOn(t, cfg, backendOf(t, kind, t.TempDir()+"/data"), worker, worker)
				code, _, out := upload(t, s.URL, "?language=ru&model=m1&engine=mock", soundBytes, "Content-Type: "+contentType)
				if code != http.StatusAccepted || out["status"] != "queued" {
					t.Fatalf("upload = %d %v", code, out)
				}
				if out := waitJob(t, s.URL, out["job_id"]); out["text"] != rawText {
					t.Errorf("job = %v", out)
				}
				req := <-got
				if req["audio_base64"] != base64.StdEncoding.EncodeToString([]byte(soundBytes)) || req["language"] != "ru" || req["model"] != "m1" {
					t.Errorf("the worker got %v", req)
				}
				eventually(t, "the recording is gone", func() bool { keys, _ := s.backend.Audio.Keys(t.Context()); return len(keys) == 0 })
			})
		}
	}
}

func TestOldRequestsStayJSON(t *testing.T) {
	ts := startServer(t, config.Config{QueueWorkers: 1}, recognize(rawText), llmAnswer(fixedText))
	for _, contentType := range []string{"", "application/json", "application/x-www-form-urlencoded", "text/plain"} {
		req, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/jobs", strings.NewReader(validBody))
		if contentType != "" {
			req.Header.Set("Content-Type", contentType)
		}
		code, _, out := send(t, req)
		if code != http.StatusAccepted {
			t.Fatalf("%q = %d %v, want 202", contentType, code, out)
		}
		waitJob(t, ts.URL, out["job_id"])
		untilServedSync(t, ts.URL)
	}
}

// stuckWorker keeps every call until the test ends.
func stuckWorker(t *testing.T) (url string, calls *atomic.Int32) {
	t.Helper()
	calls = new(atomic.Int32)
	end := make(chan struct{})
	url = serve(t, func(_ http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		calls.Add(1)
		select {
		case <-end:
		case <-r.Context().Done():
		}
	})
	t.Cleanup(func() { close(end) })
	return url, calls
}

func TestUploadRefusals(t *testing.T) {
	worker, calls := stuckWorker(t)
	s := startOn(t, withTokens(t, config.Config{Store: "dir", QueueWorkers: 1, MaxUploadMB: 1}), openData(t, t.TempDir()+"/data"), worker, worker)
	token := "Authorization: Bearer " + botToken
	if code, _, out := upload(t, s.URL, "?language=ru", soundBytes, token, "Idempotency-Key: "+oneKey); code != http.StatusAccepted {
		t.Fatalf("the first upload = %d %v", code, out)
	}
	eventually(t, "the only slot is taken", func() bool { return calls.Load() == 1 })

	big := strings.Repeat("x", 1<<20+1)
	cases := []struct {
		name, query, sound string
		headers            []string
		code               int
		errorCode          string
	}{
		{"no token", "", soundBytes, []string{"Authorization: "}, 401, ""},
		{"bad flag", "?correct=yes!", soundBytes, nil, 400, "bad_request"},
		{"long language", "?language=" + strings.Repeat("x", 1025), soundBytes, nil, 400, "bad_request"},
		{"empty", "", "", nil, 400, "bad_request"},
		{"too large", "", big, nil, 413, "too_large"},
		{"short key", "", soundBytes, []string{"Idempotency-Key: short"}, 400, "bad_request"},
		{"key with other signs", "", soundBytes, []string{"Idempotency-Key: 0123456789abcdef/../x"}, 400, "bad_request"},
		{"key of other parameters", "?language=en", soundBytes, []string{"Idempotency-Key: " + oneKey}, 422, "key_reused"},
		{"full", "", soundBytes, nil, 429, "queue_full"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, header, out := upload(t, s.URL, tc.query, tc.sound, append([]string{token}, tc.headers...)...)
			got, _ := out["error_code"].(string)
			if code != tc.code || got != tc.errorCode || out["error"] == nil {
				t.Errorf("answer = %d %v, want %d %s", code, out, tc.code, tc.errorCode)
			}
			if tc.code == 429 && header.Get("Retry-After") == "" {
				t.Error("no Retry-After")
			}
			if tc.code == 413 && out["limit_bytes"] != float64(1<<20) {
				t.Errorf("limit_bytes = %v", out["limit_bytes"])
			}
		})
	}
	t.Run("no length", func(t *testing.T) {
		req, _ := http.NewRequest(http.MethodPost, s.URL+"/v1/jobs", io.MultiReader(strings.NewReader(soundBytes)))
		if code, _, out := send(t, req, token, "Content-Type: audio/ogg"); code != http.StatusLengthRequired || out["error_code"] != "length_required" {
			t.Errorf("answer = %d %v, want 411", code, out)
		}
	})
	if keys, _ := s.backend.Audio.Keys(t.Context()); len(keys) != 1 {
		t.Errorf("%d recordings are stored, want the first one only", len(keys))
	}
}

// A client that asks first gets every refusal without sending a byte, at once.
func TestExpectContinueSendsNothingInVain(t *testing.T) {
	const hundreds = 300 << 20
	worker, calls := stuckWorker(t)
	cfg := withTokens(t, config.Config{Store: "dir", QueueWorkers: 1, MaxUploadMB: 300, WorkerAudioDir: "/audio"})
	s := startOn(t, cfg, openData(t, t.TempDir()+"/data"), worker, worker)
	ask := func(t *testing.T, path, contentType string, length int64, headers ...string) (string, map[string]any) {
		conn := rawConn(t, s.URL)
		_, _ = fmt.Fprintf(conn, "POST %s HTTP/1.1\r\nHost: test\r\nContent-Type: %s\r\nContent-Length: %d\r\nExpect: 100-continue\r\n%s\r\n\r\n", path, contentType, length, strings.Join(headers, "\r\n"))
		_ = conn.SetReadDeadline(time.Now().Add(patience))
		br := bufio.NewReader(conn)
		line, err := br.ReadString('\n')
		if err != nil || strings.HasPrefix(line, "HTTP/1.1 100") {
			return strings.TrimSpace(line), nil
		}
		resp, err := http.ReadResponse(bufio.NewReader(io.MultiReader(strings.NewReader(line), br)), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		var out map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&out)
		_, _ = io.Copy(io.Discard, resp.Body) // or the connection is not used again
		return strings.TrimSpace(line), out
	}
	token := "Authorization: Bearer " + botToken
	key := "Idempotency-Key: " + oneKey
	if line, _ := ask(t, "/v1/jobs", "audio/ogg", hundreds, token); line != "HTTP/1.1 100 Continue" {
		t.Fatalf("a good request = %q, want 100", line)
	}
	eventually(t, "the asking client is gone", func() bool { return s.active.Load() == 0 || dropClients(s) })
	if code, _, out := upload(t, s.URL, "", soundBytes, token, key); code != http.StatusAccepted {
		t.Fatalf("upload = %d %v", code, out)
	}
	eventually(t, "the only slot is taken", func() bool { return calls.Load() == 1 })

	for name, tc := range map[string]struct {
		contentType string
		length      int64
		headers     []string
		want        string
	}{
		"no token":      {"audio/ogg", hundreds, []string{"X: y"}, "HTTP/1.1 401 "},
		"too large":     {"audio/ogg", hundreds + 1, []string{token}, "HTTP/1.1 413 "},
		"known key":     {"audio/ogg", hundreds, []string{token, key}, "HTTP/1.1 200 "},
		"full":          {"audio/ogg", hundreds, []string{token}, "HTTP/1.1 429 "},
		"full, as json": {"application/json", 1000, []string{token}, "HTTP/1.1 429 "},
	} {
		started := time.Now()
		if line, out := ask(t, "/v1/jobs", tc.contentType, tc.length, tc.headers...); !strings.HasPrefix(line, tc.want) || out == nil {
			t.Errorf("%s = %q %v, want %s", name, line, out, tc.want)
		}
		eventually(t, "the handler returns", func() bool { return s.active.Load() == 0 })
		if d := time.Since(started); d > 8*time.Second { // the drain of a body that never comes takes 10
			t.Errorf("%s: the connection was held for %v", name, d)
		}
	}
}

func rawConn(t *testing.T, base string) net.Conn {
	t.Helper()
	conn, err := net.Dial("tcp", strings.TrimPrefix(base, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func dropClients(s *service) bool {
	s.CloseClientConnections()
	return false
}

func TestClientThatStopsSendingFreesThePlace(t *testing.T) {
	api.SetUploadIdleTimeout(t, 3*time.Second)
	path := t.TempDir() + "/data"
	worker := serve(t, recognize(rawText))
	s := startOn(t, config.Config{Store: "dir", QueueWorkers: 1}, openData(t, path), worker, worker)
	start := func(length int) (write func(string), answer func() string) {
		conn := rawConn(t, s.URL)
		before := s.bodies.Load()
		_, _ = fmt.Fprintf(conn, "POST /v1/jobs HTTP/1.1\r\nHost: test\r\nConnection: close\r\nContent-Type: audio/ogg\r\nContent-Length: %d\r\n\r\n", length)
		eventually(t, "the recording arrives", func() bool { return s.bodies.Load() > before })
		return func(data string) { _, _ = io.WriteString(conn, data) }, func() string {
			_ = conn.SetReadDeadline(time.Now().Add(patience))
			data, _ := io.ReadAll(conn)
			return string(data)
		}
	}
	noFiles := func() {
		t.Helper()
		if left := append(filesIn(t, path+"/audio"), filesIn(t, path+"/jobs")...); len(left) != 0 {
			t.Errorf("files stay: %v", left)
		}
	}

	write, answer := start(1000)
	write("some")
	if got := answer(); !strings.HasPrefix(got, "HTTP/1.1 408 ") || !strings.Contains(got, "upload_stalled") {
		t.Errorf("a stalled upload = %.60q, want 408", got)
	}
	noFiles()
	untilServedSync(t, s.URL)

	// Slow but steady: the end takes longer than the idle time, and it arrives.
	const size, end = 8 << 20, 35
	write, answer = start(size)
	write(strings.Repeat("x", size-end))
	for range end {
		time.Sleep(100 * time.Millisecond)
		write("x")
	}
	if got := answer(); !strings.HasPrefix(got, "HTTP/1.1 202 ") {
		t.Errorf("a slow upload = %.60q, want 202", got)
	}
	eventually(t, "the place is free", func() bool {
		code, _, _ := post(t, s.URL+"/v1/transcribe", validBody)
		return code == http.StatusOK
	})
}

// A byte now and then keeps the connection moving, but not for ever.
func TestDrippingClientIsCutOff(t *testing.T) {
	api.SetUploadIdleTimeout(t, time.Second)
	worker := serve(t, recognize(rawText))
	s := startOn(t, config.Config{Store: "dir", QueueWorkers: 1}, openData(t, t.TempDir()+"/data"), worker, worker)
	conn := rawConn(t, s.URL)
	_, _ = fmt.Fprintf(conn, "POST /v1/jobs HTTP/1.1\r\nHost: test\r\nContent-Type: audio/ogg\r\nContent-Length: 100000\r\n\r\n")
	cut := make(chan struct{})
	go func() {
		defer close(cut)
		data, _ := io.ReadAll(conn)
		// A byte sent after the answer can make the system throw the answer away.
		if len(data) > 0 && !strings.HasPrefix(string(data), "HTTP/1.1 408 ") {
			t.Errorf("answer = %.60q, want 408", data)
		}
	}()
	for {
		select {
		case <-cut:
			untilServedSync(t, s.URL)
			return
		case <-time.After(100 * time.Millisecond): // ten times faster than the idle limit
			_, _ = io.WriteString(conn, "x")
		}
	}
}

func TestDiskFullInTheMiddleOfAnUpload(t *testing.T) {
	path := t.TempDir() + "/data"
	b := openData(t, path)
	b.Audio = fullDisk{b.Audio, 1 << 20}
	worker := serve(t, recognize(rawText))
	s := startOn(t, config.Config{Store: "dir", QueueWorkers: 1}, b, worker, worker)
	for range 3 { // the only place is free again each time, and the key too
		code, header, out := upload(t, s.URL, "", strings.Repeat("x", 5<<20), "Idempotency-Key: "+oneKey)
		if code != http.StatusServiceUnavailable || out["error_code"] != "storage_failed" || header.Get("Retry-After") == "" {
			t.Fatalf("upload = %d %v, want 503 storage_failed", code, out)
		}
	}
	if left := append(filesIn(t, path+"/audio"), filesIn(t, path+"/jobs")...); len(left) != 0 {
		t.Errorf("files stay: %v", left)
	}
	if code, _ := find(t, s.URL, "Idempotency-Key: "+oneKey); code != http.StatusNotFound {
		t.Errorf("the refused job = %d, want 404", code)
	}
}

// fullDisk has room for some bytes of every recording.
type fullDisk struct {
	store.Audio
	room int64
}

func (f fullDisk) Put(ctx context.Context, key string, data io.Reader, size int64) error {
	return f.Audio.Put(ctx, key, io.MultiReader(io.LimitReader(data, f.room), diskError{}), size)
}

type diskError struct{}

func (diskError) Read([]byte) (int, error) { return 0, errDisk }

func TestSameKeyIsOneJob(t *testing.T) {
	path := t.TempDir() + "/data"
	worker, calls := stuckWorker(t)
	cfg := withTokens(t, config.Config{Store: "dir", QueueWorkers: 1, QueueBuffer: 50})
	s := startOn(t, cfg, openData(t, path), worker, worker)
	bot, other := "Authorization: Bearer "+botToken, "Authorization: Bearer "+otherToken
	key := "Idempotency-Key: " + oneKey
	if code, _ := find(t, s.URL, bot, key); code != http.StatusNotFound {
		t.Fatalf("an unknown key = %d, want 404", code)
	}

	var mu sync.Mutex
	codes, ids := map[int]int{}, map[any]bool{}
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			for {
				code, header, out := upload(t, s.URL, "?language=ru", strings.Repeat("x", 1<<20), bot, key)
				mu.Lock()
				codes[code]++
				if out["job_id"] != nil {
					ids[out["job_id"]] = true
				}
				mu.Unlock()
				if code != http.StatusConflict {
					return
				}
				if header.Get("Retry-After") == "" || out["error_code"] != "upload_in_progress" {
					t.Errorf("409 = %v without a time to wait", out)
				}
				time.Sleep(5 * time.Millisecond)
			}
		})
	}
	wg.Wait()
	if len(ids) != 1 || codes[http.StatusAccepted] != 1 || codes[http.StatusOK] != 19 {
		t.Fatalf("%d jobs, codes %v; want one job, one 202 and nineteen 200", len(ids), codes)
	}
	if n := len(filesIn(t, path+"/audio")); n != 1 {
		t.Errorf("%d recordings, want 1", n)
	}
	var id string
	for v := range ids {
		id = v.(string)
	}

	if code, _, out := upload(t, s.URL, "?language=ru", soundBytes, other, key); code != http.StatusAccepted || out["job_id"] == id {
		t.Errorf("the key of another consumer = %d %v, want its own job", code, out)
	}
	code, out := find(t, s.URL, bot, key)
	if code != http.StatusOK || out["job_id"] != id || out["status"] == nil {
		t.Errorf("found %d %v, want the job", code, out)
	}

	// The key works over a restart, for a request in JSON too.
	eventually(t, "the job runs", func() bool { return calls.Load() > 0 })
	s.stop()
	fast := serve(t, recognize(rawText))
	s = startOn(t, cfg, openData(t, path), fast, fast)
	waitJobWithToken(t, s.URL, id)
	if code, _, out := upload(t, s.URL, "?language=ru", soundBytes, bot, key); code != http.StatusOK || out["job_id"] != id || out["status"] != "done" {
		t.Errorf("after the restart = %d %v", code, out)
	}
	req, _ := http.NewRequest(http.MethodPost, s.URL+"/v1/jobs", strings.NewReader(`{"audio_base64":"`+audioB64+`","language":"ru"}`))
	if code, _, out := send(t, req, bot, key); code != http.StatusOK || out["job_id"] != id {
		t.Errorf("the same key in a JSON request = %d %v", code, out)
	}
	for _, name := range append(filesIn(t, path+"/jobs"), filesIn(t, path+"/audio")...) {
		if data, _ := os.ReadFile(path + "/jobs/" + name); bytes.Contains(data, []byte(oneKey)) || strings.Contains(name, oneKey) {
			t.Error("the key is on the disk")
		}
	}
}

func TestFindWhileTheRecordingArrives(t *testing.T) {
	worker := serve(t, recognize(rawText))
	s := startOn(t, config.Config{Store: "dir", QueueWorkers: 1}, openData(t, t.TempDir()+"/data"), worker, worker)
	conn := rawConn(t, s.URL)
	_, _ = fmt.Fprintf(conn, "POST /v1/jobs HTTP/1.1\r\nHost: test\r\nContent-Type: audio/ogg\r\nContent-Length: 4\r\nIdempotency-Key: %s\r\n\r\nso", oneKey)
	eventually(t, "the recording arrives", func() bool { return s.bodies.Load() == 1 })
	if code, out := find(t, s.URL, "Idempotency-Key: "+oneKey); code != http.StatusConflict || out["error_code"] != "upload_in_progress" {
		t.Errorf("find = %d %v, want 409", code, out)
	}
	_, _ = io.WriteString(conn, "me")
	eventually(t, "the job is there", func() bool { code, _ := find(t, s.URL, "Idempotency-Key: "+oneKey); return code == http.StatusOK })
	for _, headers := range [][]string{nil, {"Idempotency-Key: short"}} {
		if code, out := find(t, s.URL, headers...); code != http.StatusBadRequest || out["error_code"] != "bad_request" {
			t.Errorf("find with %v = %d %v, want 400", headers, code, out)
		}
	}
}

// With a shared folder a client could name the recording of another one.
func TestSharedFolderRefusesPathsOfClients(t *testing.T) {
	worker, calls := stuckWorker(t)
	cfg := dirConfig()
	cfg.WorkerAudioDir = "/audio"
	s := startOn(t, cfg, openData(t, t.TempDir()+"/data"), worker, worker)
	for _, route := range routes {
		if code, _, out := post(t, s.URL+route, `{"audio_path":"/audio/0123"}`); code != http.StatusBadRequest {
			t.Errorf("%s = %d %v, want 400", route, code, out)
		}
	}
	if calls.Load() != 0 {
		t.Error("the path reached the worker")
	}
}

func TestStopLetsAnUploadArrive(t *testing.T) {
	worker := serve(t, recognize(rawText))
	s := startOn(t, dirConfig(), openData(t, t.TempDir()+"/data"), worker, worker)
	conn := rawConn(t, s.URL)
	_, _ = fmt.Fprintf(conn, "POST /v1/jobs HTTP/1.1\r\nHost: test\r\nContent-Type: audio/ogg\r\nContent-Length: 4\r\n\r\nso")
	eventually(t, "the recording arrives", func() bool { return s.bodies.Load() == 1 })
	stopped := drainOf(t, s, 10*patience)
	if code, header, out := upload(t, s.URL, "", soundBytes); code != http.StatusServiceUnavailable || out["error_code"] != "stopping" || header.Get("Retry-After") == "" {
		t.Errorf("a new upload during the stop = %d %v", code, out)
	}
	_, _ = io.WriteString(conn, "me")
	line, _ := bufio.NewReader(conn).ReadString('\n')
	if !strings.HasPrefix(line, "HTTP/1.1 202 ") {
		t.Errorf("the upload = %q, want 202", line)
	}
	<-stopped
	if left, _ := s.backend.Jobs.Unfinished(t.Context()); len(left) != 1 || left[0].Status != job.StatusQueued {
		t.Errorf("%d jobs wait for the next start, want 1", len(left))
	}
}

func TestLogsHoldNoKeyOfARecording(t *testing.T) {
	logs := captureLogs(t)
	worker := serve(t, recognize(rawText))
	s := startOn(t, config.Config{Store: "dir", QueueWorkers: 1}, openData(t, t.TempDir()+"/data"), worker, worker)
	_, _, out := upload(t, s.URL, "", soundBytes, "Idempotency-Key: "+oneKey)
	waitJob(t, s.URL, out["job_id"])
	_, _, reused := upload(t, s.URL, "?language=en", soundBytes, "Idempotency-Key: "+oneKey)
	_, _, bad := upload(t, s.URL, "", soundBytes, "Idempotency-Key: "+oneKey+"/")
	got := logs()
	if !strings.Contains(got, "reason=key_reused") || !strings.Contains(got, "reason=bad_request") {
		t.Errorf("log:\n%s", got)
	}
	answers, _ := json.Marshal([]any{out, reused, bad})
	for _, private := range []string{oneKey, soundBytes, "recognizer", out["job_id"].(string)} {
		if strings.Contains(got, private) {
			t.Errorf("the log holds %q", private)
		}
	}
	if strings.Contains(string(answers), oneKey) {
		t.Error("an answer repeats the key")
	}
}

// captureLogs collects the log of a test. Call it before the server starts.
func captureLogs(t *testing.T) (text func() string) {
	t.Helper()
	var mu sync.Mutex
	var logs bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(writerFunc(func(p []byte) (int, error) {
		mu.Lock()
		defer mu.Unlock()
		return logs.Write(p)
	}), &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(old) })
	return func() string {
		mu.Lock()
		defer mu.Unlock()
		return logs.String()
	}
}
