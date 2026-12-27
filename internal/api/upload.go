package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/selivanov-tech/go-stt/internal/job"
	"github.com/selivanov-tech/go-stt/internal/limit"
	"github.com/selivanov-tech/go-stt/internal/store"
)

// Codes of the field error_code. A client acts on them; the text of error may change.
const (
	codeBadRequest       = "bad_request"
	codeUploadStalled    = "upload_stalled"
	codeUploadInProgress = "upload_in_progress"
	codeLengthRequired   = "length_required"
	codeTooLarge         = "too_large"
	codeKeyReused        = "key_reused"
	codeQueueFull        = "queue_full"
	codeStopping         = "stopping"
	codeStorageFailed    = "storage_failed"

	// Of a failed job.
	codeTooLong     = "too_long"
	codeUnreadable  = "unreadable_audio"
	codeGaveUp      = "gave_up"
	codeEngineError = "engine_error"
	codeWorkerAway  = "worker_unavailable"
)

const (
	keyHeader = "Idempotency-Key"
	// uploadMinRate bounds a client that sends a byte now and then: the whole upload may
	// take twice uploadIdleTimeout and the time of its size at this rate.
	uploadMinRate = 256 << 10 // bytes a second
)

// uploadIdleTimeout is how long an upload may bring nothing. A variable, so tests can
// shorten it.
var uploadIdleTimeout = 30 * time.Second

var keyPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{16,128}$`)

// refusal is an answer other than success, before the body or instead of it.
type refusal struct {
	status     int
	code       string
	msg        string
	retryAfter string
	limitBytes int64
}

func (f *refusal) body() map[string]any {
	out := map[string]any{"error": f.msg}
	if f.code != "" {
		out["error_code"] = f.code
	}
	if f.limitBytes > 0 {
		out["limit_bytes"] = f.limitBytes
	}
	return out
}

func (s *Server) refuse(w http.ResponseWriter, r *http.Request, f *refusal) {
	if f.retryAfter != "" {
		w.Header().Set("Retry-After", f.retryAfter)
	}
	slog.Warn("request refused", append(origin("job", consumerOf(r)), "reason", f.code)...)
	refuseEarly(w, r, f.status, f.body())
}

var (
	refuseStopping = &refusal{status: http.StatusServiceUnavailable, code: codeStopping, msg: stoppingMessage, retryAfter: retryAfterSeconds}
	refuseStorage  = &refusal{status: http.StatusServiceUnavailable, code: codeStorageFailed, msg: "the job cannot be stored now, try again later", retryAfter: retryAfterSeconds}
	refuseFull     = &refusal{status: http.StatusTooManyRequests, code: codeQueueFull, msg: "too many requests waiting, try again later", retryAfter: retryAfterSeconds}
	refuseUploads  = &refusal{status: http.StatusConflict, code: codeUploadInProgress, msg: "a recording with this key is being sent now", retryAfter: "5"}
	refuseKeyReuse = &refusal{status: http.StatusUnprocessableEntity, code: codeKeyReused, msg: "this key belongs to a job with other parameters"}
	refuseKey      = &refusal{status: http.StatusBadRequest, code: codeBadRequest, msg: keyHeader + " must be 16 to 128 of A-Z, a-z, 0-9, _ and -"}
)

// isRecording says whether the body is the audio itself. Everything else is JSON, also a
// request without a type, as it always was.
func isRecording(contentType string) bool {
	kind, _, err := mime.ParseMediaType(contentType)
	if err != nil {
		return false
	}
	return strings.HasPrefix(kind, "audio/") || strings.HasPrefix(kind, "video/") ||
		kind == "application/ogg" || kind == "application/octet-stream"
}

func (s *Server) handleCreate(w http.ResponseWriter, r *http.Request) {
	if isRecording(r.Header.Get("Content-Type")) {
		s.handleUpload(w, r)
		return
	}
	s.handleSubmit(w, r)
}

// handleUpload makes a job of a body that is the audio itself. Everything that can be
// refused is refused before the first byte of the body.
func (s *Server) handleUpload(w http.ResponseWriter, r *http.Request) {
	if !s.work.Enter() {
		s.refuse(w, r, refuseStopping)
		return
	}
	defer s.work.Leave()
	req, problem := uploadParams(r.URL.Query())
	if problem == nil {
		problem = s.checkSize(r.ContentLength)
	}
	if problem != nil {
		s.refuse(w, r, problem)
		return
	}
	id, release, existing, problem := s.claim(r, req)
	if problem != nil {
		s.refuse(w, r, problem)
		return
	}
	if existing != nil {
		refuseEarly(w, r, http.StatusOK, map[string]any{"job_id": existing.ID, "status": existing.Status})
		return
	}
	defer release()
	ticket, err := s.gate.Enter(limit.Low)
	if err != nil {
		release()
		s.refuse(w, r, refuseFull)
		return
	}

	j := s.newJob(r, id, req)
	j.Audio = job.Audio{Key: id, Raw: true, Size: r.ContentLength}
	body := newUploadBody(w, r)
	err = s.accept(context.WithoutCancel(r.Context()), j, body, ticket)
	switch {
	case err == nil:
		writeJSON(w, http.StatusAccepted, map[string]any{"job_id": j.ID, "status": job.StatusQueued})
		return
	case errors.Is(body.err, os.ErrDeadlineExceeded):
		problem = &refusal{status: http.StatusRequestTimeout, code: codeUploadStalled, msg: "the recording stopped arriving"}
	case body.err != nil:
		problem = &refusal{status: http.StatusBadRequest, code: codeBadRequest, msg: "the recording did not arrive whole"}
	default:
		slog.Error("job not accepted", append(origin("job", j.Consumer), "err", err)...)
		problem = refuseStorage
	}
	// Before the answer: the client may try again at once, while the rest of this body is
	// still being thrown away.
	ticket.Leave()
	release()
	if body.err != nil { // nothing more will come, so there is nothing to wait for
		slog.Warn("request refused", append(origin("job", j.Consumer), "reason", problem.code)...)
		w.Header().Set("Connection", "close")
		writeJSON(w, problem.status, problem.body())
		return
	}
	s.refuse(w, r, problem)
}

func uploadParams(q url.Values) (transcribeRequest, *refusal) {
	req := transcribeRequest{Language: q.Get("language"), Engine: q.Get("engine"), Model: q.Get("model")}
	if err := req.checkFields(); err != nil {
		return req, &refusal{status: http.StatusBadRequest, code: codeBadRequest, msg: err.Error()}
	}
	if v := q.Get("correct"); v != "" {
		correct, err := strconv.ParseBool(v)
		if err != nil {
			return req, &refusal{status: http.StatusBadRequest, code: codeBadRequest, msg: "correct must be true or false"}
		}
		req.Correct = correct
	}
	return req, nil
}

func (s *Server) checkSize(size int64) *refusal {
	most := int64(s.cfg.MaxUploadMB) << 20
	switch {
	case size < 0:
		return &refusal{status: http.StatusLengthRequired, code: codeLengthRequired, msg: "a recording needs Content-Length"}
	case size == 0:
		return &refusal{status: http.StatusBadRequest, code: codeBadRequest, msg: "the recording is empty"}
	case size > most:
		return &refusal{status: http.StatusRequestEntityTooLarge, code: codeTooLarge, msg: fmt.Sprintf("the recording is larger than %d MiB", s.cfg.MaxUploadMB), limitBytes: most}
	}
	return nil
}

// uploadBody reads a recording from a client that must keep sending.
type uploadBody struct {
	from     io.Reader
	conn     *http.ResponseController
	deadline time.Time // of the whole upload
	err      error     // what went wrong on the side of the client
}

func newUploadBody(w http.ResponseWriter, r *http.Request) *uploadBody {
	whole := 2*uploadIdleTimeout + time.Duration(float64(r.ContentLength)/uploadMinRate*float64(time.Second))
	return &uploadBody{from: r.Body, conn: http.NewResponseController(w), deadline: time.Now().Add(whole)}
}

func (b *uploadBody) Read(p []byte) (int, error) {
	next := time.Now().Add(uploadIdleTimeout)
	if next.After(b.deadline) {
		next = b.deadline
	}
	_ = b.conn.SetReadDeadline(next)
	n, err := b.from.Read(p)
	switch err {
	case nil:
	case io.EOF:
		_ = b.conn.SetReadDeadline(time.Time{})
	default:
		// net/http reads the rest of a body once more before it lets the connection go. The
		// client has had its time, so that must end at once.
		_ = b.conn.SetReadDeadline(time.Now())
		b.err = err
	}
	return n, err
}

// keyOf reads the key of a request; none is fine.
func keyOf(r *http.Request) (string, *refusal) {
	values := r.Header.Values(keyHeader)
	if len(values) == 0 {
		return "", nil
	}
	if len(values) > 1 || !keyPattern.MatchString(values[0]) {
		return "", refuseKey
	}
	return values[0], nil
}

// jobIDOf makes the id of a job from the key of its client. So the store finds the job
// without an index, two jobs with one key are impossible, and the key is kept nowhere.
func jobIDOf(consumer, key string) string {
	sum := sha256.Sum256([]byte(consumer + "\x00" + key))
	return hex.EncodeToString(sum[:16])
}

// claim gives the id for a new job. With a key it finds the job that has it, or reserves
// the id until release: of two requests at the same time one makes the job.
func (s *Server) claim(r *http.Request, req transcribeRequest) (id string, release func(), existing *job.Job, problem *refusal) {
	key, problem := keyOf(r)
	if problem != nil {
		return "", nil, nil, problem
	}
	if key == "" {
		return newID(), func() {}, nil, nil
	}
	id = jobIDOf(consumerOf(r), key)
	if existing, problem = s.jobWithKey(r.Context(), id, req); existing != nil || problem != nil {
		return "", nil, existing, problem
	}
	if _, taken := s.arriving.LoadOrStore(id, true); taken {
		return "", nil, nil, refuseUploads
	}
	release = sync.OnceFunc(func() { s.arriving.Delete(id) }) // a second call could end the arrival of another request
	// The other request may have ended between the two steps.
	if existing, problem = s.jobWithKey(r.Context(), id, req); existing != nil || problem != nil {
		release()
		return "", nil, existing, problem
	}
	return id, release, nil, nil
}

func (s *Server) jobWithKey(ctx context.Context, id string, req transcribeRequest) (*job.Job, *refusal) {
	j, err := s.jobs.Get(ctx, id)
	switch {
	case errors.Is(err, store.ErrNotFound):
		return nil, nil
	case err != nil:
		slog.Error("job not read", "err", err)
		return nil, refuseStorage
	}
	// The default engine may have changed since: only what the client names counts.
	p := j.Params
	if p.Language != req.Language || p.Model != req.Model || p.Correct != req.Correct ||
		req.Engine != "" && p.Engine != s.engineFor(req.Engine).Name() {
		return nil, refuseKeyReuse
	}
	return &j, nil
}

// handleFind is GET /v1/jobs with a key: a client that lost the id asks before it sends
// the recording again.
func (s *Server) handleFind(w http.ResponseWriter, r *http.Request) {
	key, problem := keyOf(r)
	if problem == nil && key == "" {
		problem = refuseKey
	}
	if problem != nil {
		writeJSON(w, problem.status, problem.body())
		return
	}
	id := jobIDOf(consumerOf(r), key)
	_, arriving := s.arriving.Load(id) // before the store: a job that ends its arrival is there
	j, err := s.jobs.Get(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) && arriving {
		w.Header().Set("Retry-After", refuseUploads.retryAfter)
		writeJSON(w, refuseUploads.status, refuseUploads.body())
		return
	}
	s.answerJob(w, r, j, err)
}
