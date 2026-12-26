package tgbot

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

var (
	errBusy    = errors.New("stt: queue is full")
	errJobGone = errors.New("stt: job not found")
)

const (
	submitTimeout  = time.Minute
	statusTimeout  = 10 * time.Second
	maxJobResponse = 16 << 20
)

type sttClient struct {
	base   string
	token  Secret // empty when the service has no authentication
	client *http.Client
}

// newSTT ignores proxy settings: the audio goes to our own service and nowhere else.
func newSTT(base string, token Secret) *sttClient {
	return &sttClient{base: base, token: token, client: newHTTPClient(false)}
}

type sttJob struct {
	Status        string `json:"status"`
	Text          string `json:"text"`
	CorrectedText string `json:"corrected_text"`
	Correction    struct {
		Status string `json:"status"`
	} `json:"correction"`
}

// jobRequest builds the body of POST /v1/jobs. It encodes the audio straight into
// one buffer, because a 20 MB file would pass through several copies in json.Marshal.
func jobRequest(audio []byte, language string) []byte {
	lang, _ := json.Marshal(language) // a string always marshals
	const head, middle, tail = `{"correct":true,"language":`, `,"audio_base64":"`, `"}`
	size := len(head) + len(lang) + len(middle) + base64.StdEncoding.EncodedLen(len(audio)) + len(tail)
	body := make([]byte, 0, size)
	body = append(body, head...)
	body = append(body, lang...)
	body = append(body, middle...)
	body = base64.StdEncoding.AppendEncode(body, audio)
	return append(body, tail...)
}

func (c *sttClient) submit(ctx context.Context, body []byte) (string, error) {
	const op = "stt submit"
	var out struct {
		ID string `json:"job_id"`
	}
	code, err := c.do(ctx, submitTimeout, op, http.MethodPost, "/v1/jobs", body, &out)
	switch {
	case err != nil:
		return "", err
	case code == http.StatusTooManyRequests:
		return "", errBusy
	case code != http.StatusAccepted && code != http.StatusOK:
		return "", &callError{op: op, kind: kindHTTP, code: code}
	case out.ID == "":
		return "", &callError{op: op, kind: kindDecode}
	}
	return out.ID, nil
}

func (c *sttClient) job(ctx context.Context, id string) (sttJob, error) {
	const op = "stt job"
	var j sttJob
	code, err := c.do(ctx, statusTimeout, op, http.MethodGet, "/v1/jobs/"+url.PathEscape(id), nil, &j)
	switch {
	case err != nil:
		return sttJob{}, err
	case code == http.StatusNotFound:
		return sttJob{}, errJobGone
	case code != http.StatusOK:
		return sttJob{}, &callError{op: op, kind: kindHTTP, code: code}
	}
	return j, nil
}

// do returns the HTTP status; out is filled for 2xx answers only.
func (c *sttClient) do(ctx context.Context, timeout time.Duration, op, method, path string, body []byte, out any) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, bytes.NewReader(body))
	if err != nil {
		return 0, transportError(op, err)
	}
	if method == http.MethodPost {
		req.Header.Set("Content-Type", "application/json")
	}
	if token := c.token.reveal(); token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return 0, transportError(op, err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxJobResponse))
	if err != nil {
		return 0, transportError(op, err)
	}
	if resp.StatusCode == http.StatusServiceUnavailable { // go-stt is stopping
		seconds, _ := strconv.Atoi(resp.Header.Get("Retry-After"))
		return 0, &callError{op: op, kind: kindHTTP, code: resp.StatusCode, retryAfter: time.Duration(seconds) * time.Second}
	}
	if resp.StatusCode/100 == 2 && json.Unmarshal(data, out) != nil {
		return 0, &callError{op: op, kind: kindDecode}
	}
	return resp.StatusCode, nil
}
