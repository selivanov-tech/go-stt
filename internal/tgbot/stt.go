package tgbot

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// This file is the whole contract with go-stt: the shape of requests and answers is
// known nowhere else.

var (
	errBusy    = errors.New("stt: queue is full")
	errJobGone = errors.New("stt: job not found")
)

const (
	statusTimeout  = 10 * time.Second
	maxJobResponse = 16 << 20

	// An upload may take uploadBase and a second for every uploadRate bytes. go-stt ends
	// one that stands still much earlier.
	uploadBase = time.Minute
	uploadRate = 256 << 10
	// continueTimeout is how long to wait for a refusal before the audio is sent.
	continueTimeout = 10 * time.Second
)

type sttClient struct {
	base   string
	token  Secret // empty when the service has no authentication
	client *http.Client
}

// newSTT ignores proxy settings: the audio goes to our own service and nowhere else.
func newSTT(base string, token Secret) *sttClient {
	c := newHTTPClient(false)
	c.Transport.(*http.Transport).ExpectContinueTimeout = continueTimeout
	return &sttClient{base: base, token: token, client: c}
}

// progress of a long recording. All of it done in a running job means that only the
// correction is left.
type progress struct {
	DoneS  float64 `json:"done_s"`
	TotalS float64 `json:"total_s"`
}

type sttJob struct {
	ID            string    `json:"job_id"`
	Status        string    `json:"status"`
	ErrorCode     string    `json:"error_code"`
	LimitS        float64   `json:"limit_s"`
	Text          string    `json:"text"`
	CorrectedText string    `json:"corrected_text"`
	Progress      *progress `json:"progress"`
	Correction    struct {
		Status string `json:"status"`
	} `json:"correction"`
}

// jobFailure is a job that go-stt has given up. The error text of go-stt stays out: it
// can repeat what a worker wrote.
type jobFailure struct {
	reason string // one of knownFailures or empty
	limit  time.Duration
}

var knownFailures = map[string]bool{"too_long": true, "unreadable_audio": true, "gave_up": true, "worker_unavailable": true, "engine_error": true}

func (e *jobFailure) Error() string { return strings.TrimSpace("stt: job failed " + e.reason) }

func (j sttJob) failure() *jobFailure {
	f := &jobFailure{limit: time.Duration(j.LimitS) * time.Second}
	if knownFailures[j.ErrorCode] {
		f.reason = j.ErrorCode
	}
	return f
}

// jobRequest is everything about a job except its audio.
type jobRequest struct {
	key         string
	language    string
	contentType string
}

// newJobRequest gives the same key for the same message after a restart, so go-stt finds
// the job it already has. The key says nothing about the chat to anyone without the token.
func newJobRequest(token Secret, m *message, rec *media, language string) jobRequest {
	mac := hmac.New(sha256.New, []byte(token.reveal()))
	// Everything that changes the job: go-stt refuses a known key with other settings.
	_, _ = fmt.Fprintf(mac, "recording 1\n%d\n%d\n%q\n%q\ncorrect", m.Chat.ID, m.ID, rec.UniqueID, language)
	return jobRequest{key: hex.EncodeToString(mac.Sum(nil)), language: language, contentType: contentType(rec.MimeType)}
}

// contentType passes on only the types go-stt knows; it looks into the file anyway.
func contentType(claimed string) string {
	t, _, err := mime.ParseMediaType(claimed)
	if err == nil && (strings.HasPrefix(t, "audio/") || strings.HasPrefix(t, "video/") || t == "application/ogg") {
		return t
	}
	return "application/octet-stream"
}

// find returns the job made with this key, or errJobGone.
func (c *sttClient) find(ctx context.Context, key string) (sttJob, error) {
	var j sttJob
	err := c.do(ctx, sttCall{op: "stt find", method: http.MethodGet, path: "/v1/jobs", key: key, timeout: statusTimeout}, &j)
	return j, err
}

func (c *sttClient) job(ctx context.Context, id string) (sttJob, error) {
	var j sttJob
	err := c.do(ctx, sttCall{op: "stt job", method: http.MethodGet, path: "/v1/jobs/" + url.PathEscape(id), timeout: statusTimeout}, &j)
	return j, err
}

// create streams the recording into a new job and closes it. A key go-stt knows gives
// the job of that key.
func (c *sttClient) create(ctx context.Context, r jobRequest, audio *sound) (string, error) {
	var j sttJob
	call := sttCall{
		op: "stt submit", method: http.MethodPost, key: r.key, audio: audio, contentType: r.contentType,
		path:    "/v1/jobs?" + url.Values{"language": {r.language}, "correct": {"true"}}.Encode(),
		timeout: uploadBase + time.Duration(audio.size/uploadRate)*time.Second,
	}
	if err := c.do(ctx, call, &j); err != nil {
		if ce := audio.failed.Load(); ce != nil {
			return "", ce // the audio broke off, not go-stt
		}
		return "", err
	}
	return j.ID, nil
}

type sttCall struct {
	op, method, path string
	key              string
	audio            *sound
	contentType      string
	timeout          time.Duration
}

// refusals of go-stt that may be named in the log.
var knownRefusals = map[string]bool{
	"bad_request": true, "upload_stalled": true, "upload_in_progress": true, "length_required": true,
	"too_large": true, "key_reused": true, "queue_full": true, "stopping": true, "storage_failed": true,
}

func (c *sttClient) do(ctx context.Context, call sttCall, out *sttJob) error {
	ctx, cancel := context.WithTimeout(ctx, call.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, call.method, c.base+call.path, nil)
	if err != nil {
		if call.audio != nil {
			_ = call.audio.Close()
		}
		return transportError(call.op, err)
	}
	if call.audio != nil {
		req.Header.Set("Content-Type", call.contentType)
		req.Header.Set("Expect", "100-continue") // a refusal comes before the audio is sent
		if req.ContentLength = call.audio.size; req.ContentLength == 0 {
			_ = call.audio.Close() // a body with length 0 would be sent as one of unknown length
			req.Body = http.NoBody
		} else {
			req.Body = call.audio
		}
	}
	if call.key != "" {
		req.Header.Set("Idempotency-Key", call.key)
	}
	if token := c.token.reveal(); token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return transportError(call.op, err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxJobResponse))
	if err != nil {
		return transportError(call.op, err)
	}

	switch {
	case resp.StatusCode/100 == 2:
		if json.Unmarshal(data, out) != nil || out.ID == "" {
			return &callError{op: call.op, kind: kindDecode}
		}
		return nil
	case resp.StatusCode == http.StatusNotFound && call.method == http.MethodGet:
		return errJobGone
	case resp.StatusCode == http.StatusTooManyRequests:
		return errBusy
	}
	var refusal struct {
		Code       string `json:"error_code"`
		LimitBytes int64  `json:"limit_bytes"`
	}
	_ = json.Unmarshal(data, &refusal)
	seconds, _ := strconv.Atoi(resp.Header.Get("Retry-After"))
	ce := &callError{op: call.op, kind: kindHTTP, code: resp.StatusCode, retryAfter: time.Duration(seconds) * time.Second}
	if knownRefusals[refusal.Code] {
		ce.reason = refusal.Code
	}
	if ce.reason == "too_large" {
		ce.tooBig, ce.limit = true, refusal.LimitBytes
	}
	return ce
}
