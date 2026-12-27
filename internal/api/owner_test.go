package api_test

import (
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/selivanov-tech/go-stt/internal/config"
)

// A job belongs to the consumer that made it. For anybody else it does not exist, on every
// route that leads to a job, and the answer is the one for a job that never was.
func TestJobOfAnotherConsumerDoesNotExist(t *testing.T) {
	worker := serve(t, recognize(rawText))
	s := startOn(t, withTokens(t, config.Config{Store: "dir", QueueWorkers: 1, QueueBuffer: 8}), openData(t, t.TempDir()+"/data"), worker, worker)
	bot, other, key := "Authorization: Bearer "+botToken, "Authorization: Bearer "+otherToken, "Idempotency-Key: "+oneKey
	ask := func(method, path string, headers ...string) (int, string) {
		t.Helper()
		req, err := http.NewRequest(method, s.URL+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		for _, h := range headers {
			name, value, _ := strings.Cut(h, ": ")
			req.Header.Set(name, value)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		body, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(body)
	}

	_, _, fromStream := upload(t, s.URL, "?language=ru", soundBytes, bot, key)
	_, _, fromJSON := call(t, http.MethodPost, s.URL+"/v1/jobs", validBody, "Bearer "+botToken)
	for name, id := range map[string]string{"stream": fromStream["job_id"].(string), "JSON": fromJSON["job_id"].(string)} {
		waitJobWithToken(t, s.URL, id)
		for _, method := range []string{http.MethodGet, http.MethodHead} {
			neverCode, never := ask(method, "/v1/jobs/0123456789abcdef01234567", other)
			code, body := ask(method, "/v1/jobs/"+id, other)
			if code != http.StatusNotFound || code != neverCode || body != never {
				t.Errorf("%s, %s by another consumer = %d %q; want %d %q, as for a job that never was", name, method, code, body, neverCode, never)
			}
			if code, _ := ask(method, "/v1/jobs/"+id, bot); code != http.StatusOK {
				t.Errorf("%s, %s by its own consumer = %d, want 200", name, method, code)
			}
		}
	}
	// The other routes find a job by its key.
	if code, body := ask(http.MethodGet, "/v1/jobs", other, key); code != http.StatusNotFound || strings.Contains(body, "recognizer") {
		t.Errorf("GET /v1/jobs with the key of another consumer = %d %q, want 404", code, body)
	}
	if code, _, out := upload(t, s.URL, "?language=ru", soundBytes, other, key); code != http.StatusAccepted || out["job_id"] == fromStream["job_id"] {
		t.Errorf("POST /v1/jobs with the key of another consumer = %d %v, want a job of its own", code, out)
	}
}

func TestWithoutTokensEverybodyReadsEveryJob(t *testing.T) {
	path := t.TempDir() + "/data"
	worker := serve(t, recognize(rawText))
	cfg := config.Config{Store: "dir", QueueWorkers: 1}
	s := startOn(t, withTokens(t, cfg), openData(t, path), worker, worker)
	_, _, out := call(t, http.MethodPost, s.URL+"/v1/jobs", validBody, "Bearer "+botToken)
	waitJobWithToken(t, s.URL, out["job_id"])
	s.stop()
	s = startOn(t, cfg, openData(t, path), worker, worker)
	if got := waitJob(t, s.URL, out["job_id"]); got["text"] != rawText {
		t.Errorf("job = %v", got)
	}
}
