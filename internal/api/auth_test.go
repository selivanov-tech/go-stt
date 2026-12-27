package api_test

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/selivanov-tech/go-stt/internal/api"
	"github.com/selivanov-tech/go-stt/internal/auth"
	"github.com/selivanov-tech/go-stt/internal/config"
)

var (
	botToken   = strings.Repeat("b0", 32)
	otherToken = strings.Repeat("c1", 32)
	wrongToken = strings.Repeat("d2", 32)
)

func withTokens(t *testing.T, cfg config.Config) config.Config {
	t.Helper()
	tokens, err := auth.Parse("bot:" + botToken + ",other:" + otherToken)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Tokens = tokens
	return cfg
}

// call sends a request with the given Authorization headers.
func call(t *testing.T, method, url, body string, authorization ...string) (int, http.Header, map[string]any) {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	for _, value := range authorization {
		req.Header.Add("Authorization", value)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Errorf("%s: %v", method, err)
		return 0, nil, nil
	}
	defer func() { _ = resp.Body.Close() }()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	_, _ = io.Copy(io.Discard, resp.Body) // or the connection is not used again
	return resp.StatusCode, resp.Header, out
}

// workerWithHealth serves both worker routes and counts transcriptions.
func workerWithHealth(transcriptions chan<- struct{}) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/health" {
			transcriptions <- struct{}{}
		}
		recognize(rawText)(w, r)
	}
}

func waitJobAs(t *testing.T, base, authorization string, id any) map[string]any {
	t.Helper()
	for range 1000 {
		code, _, out := call(t, http.MethodGet, base+"/v1/jobs/"+id.(string), "", authorization)
		if code != http.StatusOK {
			t.Fatalf("job = %d %v", code, out)
		}
		if out["status"] == "done" || out["status"] == "failed" {
			return out
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("the job did not finish")
	return nil
}

func TestRightTokenPassesOnEveryRoute(t *testing.T) {
	ts := startServer(t, withTokens(t, config.Config{QueueWorkers: 1, QueueBuffer: 4}), workerWithHealth(make(chan struct{}, 10)), llmAnswer(fixedText))
	for _, authorization := range []string{"Bearer " + botToken, "Bearer " + otherToken} {
		if code, _, _ := call(t, http.MethodGet, ts.URL+"/v1/engines", "", authorization); code != http.StatusOK {
			t.Errorf("engines = %d, want 200", code)
		}
		if code, _, out := call(t, http.MethodPost, ts.URL+"/v1/transcribe", validBody, authorization); code != http.StatusOK || out["text"] != rawText {
			t.Errorf("transcribe = %d %v", code, out)
		}
		code, _, out := call(t, http.MethodPost, ts.URL+"/v1/jobs", validBody, authorization)
		if code != http.StatusAccepted {
			t.Fatalf("jobs = %d %v, want 202", code, out)
		}
		if j := waitJobAs(t, ts.URL, authorization, out["job_id"]); j["text"] != rawText {
			t.Errorf("job = %v", j)
		}
	}
}

func TestBadTokenGets401AndNothingElse(t *testing.T) {
	transcriptions := make(chan struct{}, 10)
	ts := startServer(t, withTokens(t, config.Config{QueueWorkers: 1}), workerWithHealth(transcriptions), llmAnswer(fixedText))
	bad := map[string][]string{
		"missing":      nil,
		"wrong":        {"Bearer " + wrongToken},
		"other scheme": {"Basic " + botToken},
		"no scheme":    {botToken},
		"empty":        {"Bearer "},
		"cut":          {"Bearer " + botToken[1:]},
		"two headers":  {"Bearer " + botToken, "Bearer " + botToken},
	}
	requests := [][2]string{
		{http.MethodGet, "/v1/engines"},
		{http.MethodPost, "/v1/transcribe"},
		{http.MethodPost, "/v1/jobs"},
		{http.MethodGet, "/v1/jobs/0123456789abcdef01234567"},
		{http.MethodGet, "/v1/unknown"},
		{http.MethodDelete, "/v1/jobs"},
	}
	for name, headers := range bad {
		for _, r := range requests {
			code, header, out := call(t, r[0], ts.URL+r[1], validBody, headers...)
			if code != http.StatusUnauthorized || header.Get("WWW-Authenticate") != "Bearer" || out["error"] == nil {
				t.Errorf("%s, %s %s = %d, WWW-Authenticate %q, %v", name, r[0], r[1], code, header.Get("WWW-Authenticate"), out)
			}
		}
	}
	if len(transcriptions) != 0 {
		t.Errorf("%d transcriptions ran without a valid token", len(transcriptions))
	}
	for _, path := range []string{"/healthz", "/version"} {
		if code, _, _ := call(t, http.MethodGet, ts.URL+path, ""); code != http.StatusOK {
			t.Errorf("%s without a token = %d, want 200", path, code)
		}
	}
}

func TestNoSpellingOfAPathAvoidsTheCheck(t *testing.T) {
	ts := startServer(t, withTokens(t, config.Config{QueueWorkers: 1}), workerWithHealth(make(chan struct{}, 10)), llmAnswer(fixedText))
	for _, target := range []string{"//v1/engines", "/v1//engines", "/./v1/engines", "/x/../v1/engines", "/%761/engines", "/v1%2Fengines", "/V1/engines", "/healthz/../v1/engines", "http://test/v1/engines"} {
		conn := rawPost(t, ts.URL, "/unused", "", 0) // opens a connection; its own answer is 404
		_, _ = io.WriteString(conn, "GET "+target+" HTTP/1.1\r\nHost: test\r\n\r\n")
		_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		br := bufio.NewReader(conn)
		for _, first := range []bool{true, false} {
			resp, err := http.ReadResponse(br, nil)
			if err != nil {
				t.Fatalf("%s: %v", target, err)
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if !first && resp.StatusCode < 300 {
				t.Errorf("%s without a token = %d", target, resp.StatusCode)
			}
		}
	}
}

func TestUnauthorizedTakesNoPlace(t *testing.T) {
	api.SetUnauthorizedDrainTimeout(t, time.Second)
	atWorker, release := make(chan struct{}, 10), make(chan struct{})
	ts := startServer(t, withTokens(t, config.Config{QueueWorkers: 1}), func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		atWorker <- struct{}{}
		<-release
		recognize(rawText)(w, r)
	}, llmAnswer(fixedText))

	// Unfinished bodies without a token stay open; the only place must remain free.
	for _, route := range routes {
		conn := rawPost(t, ts.URL, route, validBody, len(validBody)+10)
		_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		started := time.Now()
		br := bufio.NewReader(conn)
		resp, err := http.ReadResponse(br, nil)
		if err != nil {
			t.Fatal(err)
		}
		answer, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized || err != nil || !json.Valid(answer) {
			t.Errorf("%s with an unfinished body = %d %q, %v", route, resp.StatusCode, answer, err)
		}
		if d := time.Since(started); d > 800*time.Millisecond {
			t.Errorf("%s: 401 came after %v: the service waited for the body", route, d)
		}
		defer func() {
			if _, err := br.ReadByte(); err == nil || isTimeout(err) {
				t.Errorf("%s: %v, want the connection closed after the drain time", route, err)
			}
		}()
	}
	_, _, job := call(t, http.MethodPost, ts.URL+"/v1/jobs", validBody, "Bearer "+botToken)
	if job["job_id"] == nil {
		t.Fatalf("a valid request beside refused ones: %v", job)
	}
	<-atWorker

	// The service is full now: a bad token still gets 401, a good one 429.
	big := `{"audio_base64":"` + strings.Repeat("A", 24<<20) + `"}`
	for _, route := range routes {
		for range 5 {
			if code, _, _ := call(t, http.MethodPost, ts.URL+route, big, "Bearer "+wrongToken); code != http.StatusUnauthorized {
				t.Errorf("24 MiB to %s with a wrong token = %d, want 401", route, code)
			}
		}
		if code, _, _ := call(t, http.MethodPost, ts.URL+route, validBody, "Bearer "+botToken); code != http.StatusTooManyRequests {
			t.Errorf("%s with the right token = %d, want 429", route, code)
		}
	}
	close(release)
	waitJobAs(t, ts.URL, "Bearer "+botToken, job["job_id"])
}

func TestWithoutTokensTheHeaderIsIgnored(t *testing.T) {
	ts := startServer(t, config.Config{QueueWorkers: 1}, recognize(rawText), llmAnswer(fixedText))
	for _, headers := range [][]string{nil, {"Bearer " + wrongToken}} {
		if code, _, out := call(t, http.MethodPost, ts.URL+"/v1/transcribe", validBody, headers...); code != http.StatusOK || out["text"] != rawText {
			t.Errorf("transcribe with %d headers = %d %v, want the old behaviour", len(headers), code, out)
		}
	}
}

func TestLogsNameTheConsumerWithoutTokens(t *testing.T) {
	var mu sync.Mutex
	var logs bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(writerFunc(func(p []byte) (int, error) {
		mu.Lock()
		defer mu.Unlock()
		return logs.Write(p)
	}), &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(old) }) // after the server stops

	atWorker, release := make(chan struct{}, 10), make(chan struct{})
	ts := startServer(t, withTokens(t, config.Config{QueueWorkers: 1}), func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		atWorker <- struct{}{}
		<-release
		recognize(rawText)(w, r)
	}, llmAnswer(fixedText))

	var answers []map[string]any
	_, _, job := call(t, http.MethodPost, ts.URL+"/v1/jobs", validBody, "Bearer "+botToken)
	<-atWorker
	for _, route := range routes {
		_, _, refused := call(t, http.MethodPost, ts.URL+route, validBody, "Bearer "+otherToken)
		_, _, unknown := call(t, http.MethodPost, ts.URL+route, validBody, "Bearer "+wrongToken)
		answers = append(answers, refused, unknown)
	}
	close(release)
	answers = append(answers, job, waitJobAs(t, ts.URL, "Bearer "+botToken, job["job_id"]))
	for range 200 { // the job gives its place back just after it is done
		code, _, out := call(t, http.MethodPost, ts.URL+"/v1/transcribe", validBody, "Bearer "+otherToken)
		answers = append(answers, out)
		if code == http.StatusOK {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}

	mu.Lock()
	defer mu.Unlock()
	got := logs.String()
	t.Logf("log:\n%s", got)
	for _, want := range []string{
		"msg=transcription route=job consumer=bot",
		"msg=transcription route=sync consumer=other",
		`msg="request refused" route=sync consumer=other reason=queue_full`,
		`msg="request refused" route=job consumer=other reason=queue_full`,
		`msg="request refused" reason=unauthorized`,
	} {
		if !strings.Contains(got, want) {
			t.Errorf("the log has no %q", want)
		}
	}
	body, _ := json.Marshal(answers)
	for _, token := range []string{botToken, otherToken, wrongToken} {
		if strings.Contains(got, token) || strings.Contains(string(body), token) {
			t.Error("a token is in the log or in an answer")
		}
	}
}
