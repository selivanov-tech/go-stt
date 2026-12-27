// Package api is the HTTP surface: a sync transcribe path (fast, for interactive
// dictation) and an async queued job path (for many devices / batch).
package api

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/selivanov-tech/go-stt/internal/buildinfo"
	"github.com/selivanov-tech/go-stt/internal/config"
	"github.com/selivanov-tech/go-stt/internal/correct"
	"github.com/selivanov-tech/go-stt/internal/drain"
	"github.com/selivanov-tech/go-stt/internal/engine"
	"github.com/selivanov-tech/go-stt/internal/job"
	"github.com/selivanov-tech/go-stt/internal/limit"
	"github.com/selivanov-tech/go-stt/internal/queue"
	"github.com/selivanov-tech/go-stt/internal/store"
)

const (
	maxRequestBytes   = 32 << 20 // 32 MiB: generous for inline base64 audio
	maxFieldBytes     = 1 << 10  // engine, model and language
	maxURLChars       = 2048
	maxPathChars      = 4096
	maxErrorBytes     = 2 << 10
	retryAfterSeconds = "30"
	stoppingMessage   = "the service is stopping, try again later"
)

// A client that stops sending or stops reading is cut off after this long. Variables,
// so tests can shorten them.
var (
	bodyReadTimeout      = time.Minute
	responseWriteTimeout = time.Minute
)

type Server struct {
	cfg       config.Config
	queue     queue.Queue
	jobs      store.Jobs
	audio     store.Audio
	gate      *limit.Gate
	corrector *correct.Corrector

	arriving sync.Map // ids of jobs with a key whose recording is on its way

	tickets sync.Map       // job id → *limit.Ticket of a job that waits in the queue
	work    *drain.Tracker // what a clean stop waits for
	cut     context.Context
	cutOff  context.CancelFunc // ends the sync requests when a clean stop runs out of time

	lastJob atomic.Int64 // when the last job finished, in Unix nanoseconds
}

// Option changes a part of NewServer.
type Option func(*Server)

// WithAudio sets where the audio of jobs is kept. Without it that is memory. Durable
// jobs need durable audio.
func WithAudio(a store.Audio) Option { return func(s *Server) { s.audio = a } }

// NewServer applies the limits of cfg to both routes and starts to consume q. q must
// run a submitted job without waiting for others (cfg.MaxInFlight workers), or a job
// waits twice.
func NewServer(cfg config.Config, q queue.Queue, jobs store.Jobs, opts ...Option) *Server {
	if cfg.EngineTimeout <= 0 {
		cfg.EngineTimeout = config.DefaultEngineTimeout
	}
	if cfg.CorrectTimeout <= 0 {
		cfg.CorrectTimeout = config.DefaultCorrectTimeout
	}
	if cfg.MaxUploadMB <= 0 {
		cfg.MaxUploadMB = config.MaxInlineUploadMB
	}
	if cfg.MaxJobSeconds <= 0 {
		cfg.MaxJobSeconds = config.DefaultMaxJobSeconds
	}
	if cfg.WindowSeconds <= 0 {
		cfg.WindowSeconds, cfg.OverlapSeconds = config.DefaultWindowSeconds, config.DefaultOverlapSeconds
	}
	if cfg.WindowTimeout <= 0 {
		cfg.WindowTimeout = config.DefaultWindowTimeout
	}
	if cfg.WorkerWait <= 0 {
		cfg.WorkerWait = config.DefaultWorkerWait
	}
	if cfg.LongWindows <= 0 {
		cfg.LongWindows = cfg.QueueWorkers - 1 // one slot stays free for short recordings
	}
	if cfg.CorrectParallel <= 0 {
		cfg.CorrectParallel = config.DefaultCorrectParallel
	}
	if cfg.JobTTL <= 0 {
		cfg.JobTTL = config.DefaultJobTTL
	}
	s := &Server{
		cfg:   cfg,
		queue: q,
		jobs:  jobs,
		audio: store.NewMemoryAudio(),
		gate:  limit.New(cfg.QueueWorkers, cfg.QueueBuffer),
		work:  drain.New(),
		corrector: correct.New(correct.Config{
			APIKey:    cfg.CorrectAPIKey,
			Model:     cfg.CorrectModel,
			BaseURL:   cfg.CorrectBaseURL,
			Timeout:   cfg.CorrectTimeout,
			Providers: cfg.CorrectProviders,
			Parallel:  cfg.CorrectParallel,
		}),
	}
	s.gate.LimitLong(cfg.LongWindows)
	s.cut, s.cutOff = context.WithCancel(context.Background())
	for _, opt := range opts {
		opt(s)
	}
	q.Consume(s.runJob)
	return s
}

func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("GET /version", s.handleVersion)

	// The handlers live only behind the check, so no spelling of a path avoids it.
	v1 := http.NewServeMux()
	v1.HandleFunc("GET /v1/engines", s.handleEngines)
	v1.HandleFunc("POST /v1/transcribe", s.handleSync)
	v1.HandleFunc("POST /v1/jobs", s.handleCreate)
	v1.HandleFunc("GET /v1/jobs", s.handleFind)
	v1.HandleFunc("GET /v1/jobs/{id}", s.handleJob)
	mux.Handle("/v1/", s.authenticate(v1))
	return mux
}

type transcribeRequest struct {
	AudioURL    string `json:"audio_url,omitempty"`
	AudioPath   string `json:"audio_path,omitempty"`
	AudioBase64 string `json:"audio_base64,omitempty"`
	Language    string `json:"language,omitempty"`
	Engine      string `json:"engine,omitempty"`
	Model       string `json:"model,omitempty"`
	Correct     bool   `json:"correct,omitempty"`
}

func (r transcribeRequest) audio() engine.AudioRef {
	return engine.AudioRef{URL: r.AudioURL, Path: r.AudioPath, Base64: r.AudioBase64}
}

func (r transcribeRequest) hasAudio() bool {
	return r.AudioURL != "" || r.AudioPath != "" || r.AudioBase64 != ""
}

func (r transcribeRequest) checkFields() error {
	for name, value := range map[string]string{"engine": r.Engine, "model": r.Model, "language": r.Language} {
		if len(value) > maxFieldBytes {
			return fmt.Errorf("%s is longer than %d bytes", name, maxFieldBytes)
		}
	}
	return nil
}

// decodeTranscribe reads the body to its end. The decoder stops at the closing brace,
// and net/http would wait for the rest of an unfinished body before every answer.
func decodeTranscribe(body io.Reader) (transcribeRequest, error) {
	var req transcribeRequest
	err := json.NewDecoder(body).Decode(&req)
	_, restErr := io.Copy(io.Discard, body)
	switch {
	case err != nil:
		return req, fmt.Errorf("invalid json: %w", err)
	case restErr != nil:
		return req, fmt.Errorf("unfinished body: %w", restErr)
	case !req.hasAudio():
		return req, errors.New("one of audio_path, audio_url, audio_base64 is required")
	}
	if err := req.checkFields(); err != nil {
		return req, err
	}
	// A job record keeps both. The error leaves the value out: a URL can carry a signature.
	if utf8.RuneCountInString(req.AudioURL) > maxURLChars {
		return req, fmt.Errorf("audio_url is longer than %d characters", maxURLChars)
	}
	if utf8.RuneCountInString(req.AudioPath) > maxPathChars {
		return req, fmt.Errorf("audio_path is longer than %d characters", maxPathChars)
	}
	return req, nil
}

func (s *Server) engineFor(spec string) engine.Engine {
	return engine.Build(spec, s.cfg.WorkerURL, s.cfg.EngineTimeout)
}

// params resolves the default engine now, so a stored job does not change its engine
// when the setting does.
func (s *Server) params(r transcribeRequest) job.Params {
	spec := r.Engine
	if spec == "" {
		spec = s.cfg.DefaultEngine
	}
	return job.Params{Engine: s.engineFor(spec).Name(), Model: r.Model, Language: r.Language, Correct: r.Correct}
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"status":         "ok",
		"profile":        s.cfg.Profile,
		"default_engine": s.cfg.DefaultEngine,
		"worker_url":     s.cfg.WorkerURL,
	})
}

// handleEngines lists the worker's engines with their install status, so a client
// can see which local models are ready before it sends audio.
func (s *Server) handleEngines(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.cfg.WorkerURL+"/health", nil)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		writeError(w, http.StatusBadGateway, "worker unreachable: "+err.Error())
		return
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("worker health returned %d", resp.StatusCode))
		return
	}

	var health struct {
		Catalog []map[string]any `json:"catalog"`
		Loaded  []string         `json:"loaded"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&health); err != nil {
		writeError(w, http.StatusBadGateway, "decode worker health: "+err.Error())
		return
	}
	for _, e := range health.Catalog {
		if key, ok := e["key"].(string); ok {
			e["spec"] = "python:" + key
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"default_engine": s.cfg.DefaultEngine,
		"engines":        health.Catalog,
		"loaded":         health.Loaded,
	})
}

func (s *Server) handleSync(w http.ResponseWriter, r *http.Request) {
	req, ticket, ok := s.admit(w, r, limit.High)
	if !ok {
		return
	}
	defer s.work.Leave() // after the answer: a clean stop waits for it
	defer ticket.Leave()
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	defer context.AfterFunc(s.cut, cancel)()

	from := origin("sync", consumerOf(r))
	waited, err := waitForSlot(ctx, ticket.Wait)
	var out job.Result
	if err != nil {
		logFailure(from, err)
	} else {
		out, err = s.transcribe(ctx, ticket, append(from, waited...), req.audio(), s.params(req), 0)
	}
	ticket.Leave() // before the answer: a client that does not read it must not hold the place
	switch {
	case err != nil && s.cut.Err() != nil:
		w.Header().Set("Retry-After", retryAfterSeconds)
		writeError(w, http.StatusServiceUnavailable, stoppingMessage)
	case err != nil:
		writeError(w, syncErrorCode(err, req), err.Error())
	default:
		writeJSON(w, http.StatusOK, out)
	}
}

// syncErrorCode passes on the worker's verdict about the audio itself (unreadable,
// too long) and about a path that the client named. Everything else is a fault behind
// this service.
func syncErrorCode(err error, req transcribeRequest) int {
	var we *engine.WorkerError
	if !errors.As(err, &we) {
		return http.StatusBadGateway
	}
	switch we.Code {
	case http.StatusBadRequest, http.StatusRequestEntityTooLarge:
		return we.Code
	case http.StatusForbidden, http.StatusNotFound:
		if req.AudioPath != "" {
			return http.StatusBadRequest
		}
	}
	return http.StatusBadGateway
}

// admit takes a place for the request and reads its body. With no place free it
// answers 429 at once and keeps nothing of the body in memory; during a clean stop it
// answers 503. After ok the caller must call ticket.Leave and s.work.Leave.
func (s *Server) admit(w http.ResponseWriter, r *http.Request, p limit.Priority) (_ transcribeRequest, _ *limit.Ticket, ok bool) {
	if !s.work.Enter() {
		slog.Warn("request refused", append(origin(routeOf(p), consumerOf(r)), "reason", "stopping")...)
		w.Header().Set("Retry-After", retryAfterSeconds)
		refuseEarly(w, r, http.StatusServiceUnavailable, refuseStopping.body())
		return transcribeRequest{}, nil, false
	}
	defer func() {
		if !ok {
			s.work.Leave()
		}
	}()

	// A stalled upload must not hold its place for long. net/http lifts the deadline at
	// the end of the body; for a body that never ends it must stay, because net/http
	// reads the rest once more before it sends the answer.
	_ = http.NewResponseController(w).SetReadDeadline(time.Now().Add(bodyReadTimeout))
	body := http.MaxBytesReader(w, r.Body, maxRequestBytes)

	ticket, err := s.gate.Enter(p)
	if err != nil {
		slog.Warn("request refused", append(origin(routeOf(p), consumerOf(r)), "reason", "queue_full")...)
		w.Header().Set("Retry-After", retryAfterSeconds)
		if expectsContinue(r) {
			refuseEarly(w, r, refuseFull.status, refuseFull.body())
			return transcribeRequest{}, nil, false
		}
		// Read the body to its end: a client still sending it could see a broken
		// connection instead of the answer.
		_, _ = io.Copy(io.Discard, body)
		writeJSON(w, refuseFull.status, refuseFull.body())
		return transcribeRequest{}, nil, false
	}
	req, err := decodeTranscribe(body)
	if err == nil && req.AudioPath != "" && s.cfg.WorkerAudioDir != "" {
		// The worker sees the recordings of every consumer there.
		err = errors.New("audio_path is not accepted by this service")
	}
	if err != nil {
		ticket.Leave()
		writeError(w, http.StatusBadRequest, err.Error())
		return req, nil, false
	}
	return req, ticket, true
}

// waitForSlot returns the first attributes of the log line.
func waitForSlot(ctx context.Context, wait func(context.Context) error) ([]any, error) {
	arrived := time.Now()
	if err := wait(ctx); err != nil {
		return nil, err
	}
	return []any{"wait_ms", time.Since(arrived).Milliseconds()}, nil
}

func logFailure(attrs []any, err error) {
	slog.Warn("transcription", append(attrs, "state", "failed", "reason", failureKind(err))...)
}

// transcribe runs the engine in the slot of the ticket, frees the slot and corrects the
// text if asked. It writes one log line that starts with attrs: numbers and states only,
// never text, audio or anything the client or an upstream service wrote. patience is how
// long it waits for a worker that takes no connections.
func (s *Server) transcribe(ctx context.Context, ticket *limit.Ticket, attrs []any, audio engine.AudioRef, p job.Params, patience time.Duration) (job.Result, error) {
	begin := time.Now()
	res, err := s.callEngine(ctx, audio, p, patience)
	ticket.Done()
	attrs = append(attrs, "engine_ms", time.Since(begin).Milliseconds())
	if err != nil {
		logFailure(attrs, err)
		return job.Result{}, err
	}

	out := job.Result{Result: res}
	attrs = append(attrs, "state", "done", "audio_s", res.AudioDurationS, "chars", utf8.RuneCountInString(res.Text))
	if p.Correct {
		c := s.corrector.Correct(ctx, res.Text)
		out.CorrectedText, out.Correction = c.Text, &c.Info
		attrs = append(attrs, "correction", c.Info.Status, "correction_ms", c.Info.LatencyMS)
		if c.Failure != "" {
			attrs = append(attrs, "correction_reason", c.Failure)
		}
		if c.Info.CostUSD != nil {
			attrs = append(attrs, "cost_usd", *c.Info.CostUSD)
		}
	}
	slog.Info("transcription", attrs...)
	return out, nil
}

func (s *Server) callEngine(ctx context.Context, audio engine.AudioRef, p job.Params, patience time.Duration) (res engine.Result, err error) {
	eng := s.engineFor(p.Engine)
	err = s.callWorker(ctx, s.cfg.EngineTimeout, patience, func(ctx context.Context) (err error) {
		res, err = eng.Transcribe(ctx, audio, engine.Options{Language: p.Language, Model: p.Model})
		return err
	})
	return res, err
}

// callWorker bounds one call in time and repeats it while the worker takes no
// connections, for as long as patience lasts.
func (s *Server) callWorker(ctx context.Context, timeout, patience time.Duration, call func(context.Context) error) error {
	giveUp := time.Now().Add(patience)
	for {
		callCtx, cancel := context.WithTimeout(ctx, timeout)
		err := call(callCtx)
		cancel()
		if !engine.Unreachable(err) || !time.Now().Before(giveUp) {
			return err
		}
		select {
		case <-time.After(workerRetryPause):
		case <-ctx.Done():
			return ctx.Err()
		case <-s.work.Stopping().Done():
			return context.Canceled // the job waits for the next start instead
		}
	}
}

// failureKind names an error for the log. The error itself may hold paths, URLs or
// a message of the worker.
func failureKind(err error) string {
	var we *engine.WorkerError
	switch {
	case errors.As(err, &we):
		return "worker_" + strconv.Itoa(we.Code)
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case engine.Unreachable(err):
		return "worker_unreachable"
	case engine.Lost(err):
		return "worker_lost"
	default:
		return "engine_error"
	}
}

func (s *Server) handleVersion(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{
		"commit":     buildinfo.Commit,
		"build_time": buildinfo.BuildTime,
	})
}

func newID() string {
	b := make([]byte, 12)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	// net/http lifts this deadline after the answer.
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(responseWriteTimeout))
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": clip(msg)})
}

// clip bounds an error text: it can repeat a field of the request in full.
func clip(msg string) string {
	if len(msg) <= maxErrorBytes {
		return msg
	}
	return strings.ToValidUTF8(msg[:maxErrorBytes], "") + "… (cut)"
}
