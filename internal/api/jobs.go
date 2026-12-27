package api

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"strings"
	"time"

	"github.com/selivanov-tech/go-stt/internal/correct"
	"github.com/selivanov-tech/go-stt/internal/engine"
	"github.com/selivanov-tech/go-stt/internal/job"
	"github.com/selivanov-tech/go-stt/internal/limit"
	"github.com/selivanov-tech/go-stt/internal/store"
)

// maxAttempts bounds the starts of one stored job, or of one window of it: a recording that
// kills the worker or the service must not do it forever.
const maxAttempts = 3

const storageAttempts = 3

// Variables, so tests can shorten them.
var (
	workerPatience    = 2 * time.Minute // how long a stored job from JSON waits for a worker that is down
	workerRetryPause  = time.Second     // grows while the worker is away
	maxWorkerPause    = 15 * time.Second
	storageRetryPause = time.Second
)

// jobView is a job as the API shows it. The record holds more: the consumer, the
// attempts and where the audio is stay inside.
type jobView struct {
	ID               string           `json:"job_id"`
	Status           job.Status       `json:"status"`
	Engine           string           `json:"engine,omitempty"`
	Model            string           `json:"model,omitempty"`
	Text             string           `json:"text,omitempty"`
	CorrectedText    string           `json:"corrected_text,omitempty"`
	Correction       *correct.Info    `json:"correction,omitempty"`
	Error            string           `json:"error,omitempty"`
	ErrorCode        string           `json:"error_code,omitempty"`
	LimitS           int              `json:"limit_s,omitempty"`
	Progress         *progress        `json:"progress,omitempty"`
	LatencyMS        int64            `json:"latency_ms,omitempty"`
	DetectedLanguage string           `json:"detected_language,omitempty"`
	AudioDurationS   float64          `json:"audio_duration_s,omitempty"`
	Segments         []engine.Segment `json:"segments,omitempty"`
}

// progress is there for a long recording at work, once its length is known.
type progress struct {
	DoneS  int `json:"done_s"`
	TotalS int `json:"total_s"`
}

func viewOf(j job.Job) jobView {
	v := jobView{ID: j.ID, Status: j.Status, Engine: j.Params.Engine, Error: j.Error, ErrorCode: j.ErrorCode, LimitS: j.LimitS}
	if w := j.Windows; w != nil && w.TotalS > 0 {
		total := int(math.Ceil(w.TotalS))
		v.Progress = &progress{DoneS: min(int(w.DoneS), total), TotalS: total}
		if w.Complete {
			v.Progress.DoneS = total
		}
	}
	if r := j.Result; r != nil {
		v.Engine, v.Model, v.Text = r.Engine, r.Model, r.Text
		v.CorrectedText, v.Correction = r.CorrectedText, r.Correction
		v.LatencyMS, v.DetectedLanguage = r.LatencyMS, r.DetectedLanguage
		v.AudioDurationS, v.Segments = r.AudioDurationS, r.Segments
	}
	return v
}

func (s *Server) handleJob(w http.ResponseWriter, r *http.Request) {
	j, err := s.jobs.Get(r.Context(), r.PathValue("id"))
	s.answerJob(w, r, j, err)
}

// answerJob is the only way of a job to a client. With tokens a job belongs to the consumer
// that made it; for the others it does not exist.
func (s *Server) answerJob(w http.ResponseWriter, r *http.Request, j job.Job, err error) {
	if err == nil && s.cfg.Tokens.Len() > 0 && j.Consumer != consumerOf(r) {
		err = store.ErrNotFound
	}
	switch {
	case errors.Is(err, store.ErrNotFound):
		writeError(w, http.StatusNotFound, "job not found")
	case err != nil:
		slog.Error("job not read", "err", err)
		w.Header().Set("Retry-After", retryAfterSeconds)
		writeError(w, http.StatusServiceUnavailable, "the job cannot be read now, try again later")
	default:
		writeJSON(w, http.StatusOK, viewOf(j))
	}
}

func (s *Server) handleSubmit(w http.ResponseWriter, r *http.Request) {
	req, ticket, ok := s.admit(w, r, limit.Low)
	if !ok {
		return
	}
	defer s.work.Leave()
	id, release, existing, problem := s.claim(r, req)
	if problem != nil || existing != nil {
		ticket.Leave()
		if problem != nil {
			if problem.retryAfter != "" {
				w.Header().Set("Retry-After", problem.retryAfter)
			}
			writeJSON(w, problem.status, problem.body())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"job_id": existing.ID, "status": existing.Status})
		return
	}
	defer release()
	j := s.newJob(r, id, req)
	j.Audio = job.Audio{URL: req.AudioURL, Path: req.AudioPath}
	if req.AudioBase64 != "" {
		j.Audio.Key, j.Audio.Size = j.ID, int64(len(req.AudioBase64))
	}
	// A client that leaves now must not stop the job halfway into the store.
	if err := s.accept(context.WithoutCancel(r.Context()), j, strings.NewReader(req.AudioBase64), ticket); err != nil {
		ticket.Leave()
		slog.Error("job not accepted", append(origin("job", j.Consumer), "err", err)...)
		w.Header().Set("Retry-After", retryAfterSeconds)
		writeError(w, http.StatusServiceUnavailable, "queue unavailable, try again later")
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"job_id": j.ID, "status": job.StatusQueued})
}

func (s *Server) newJob(r *http.Request, id string, req transcribeRequest) job.Job {
	return job.Job{ID: id, Status: job.StatusQueued, Params: s.params(req), Consumer: consumerOf(r), CreatedAt: time.Now()}
}

// accept stores the audio, then the job, then queues it. After an error nothing of the
// job is left; after nil the ticket belongs to the job.
func (s *Server) accept(ctx context.Context, j job.Job, audio io.Reader, ticket *limit.Ticket) error {
	undo := func() {
		_ = s.jobs.Delete(ctx, j.ID)
		s.deleteAudio(ctx, j.Audio.Key)
	}
	if j.Audio.Key != "" {
		if err := s.audio.Put(ctx, j.Audio.Key, audio, j.Audio.Size); err != nil {
			undo()
			return err
		}
	}
	if err := s.jobs.Put(ctx, j); err != nil {
		undo()
		return err
	}
	s.tickets.Store(j.ID, ticket)
	if !s.cfg.Durable() {
		s.work.Add() // a clean stop waits for this job, because it cannot outlive the process
	}
	if err := s.queue.Submit(j.ID); err != nil {
		s.tickets.Delete(j.ID)
		if !s.cfg.Durable() {
			s.work.Leave()
		}
		undo()
		return err
	}
	return nil
}

// runJob handles one id of the queue.
func (s *Server) runJob(ctx context.Context, id string) {
	ticket := s.ticketOf(id)
	defer ticket.Leave()
	if !s.cfg.Durable() {
		defer s.work.Leave()
	}
	var j job.Job
	err := retryStorage(ctx, func() (err error) {
		j, err = s.jobs.Get(ctx, id)
		return err
	})
	if err != nil {
		slog.Error("job not read", "err", err)
		return
	}
	for j.Unfinished() && s.attempt(ctx, ticket, &j) {
	}
}

func (s *Server) ticketOf(id string) *limit.Ticket {
	if t, ok := s.tickets.LoadAndDelete(id); ok {
		return t.(*limit.Ticket)
	}
	return s.gate.Reserve(limit.Low)
}

// attempt waits for a slot and does one piece of the job: the whole transcription, or one
// window of a long recording. It returns true when the job has more to do.
func (s *Server) attempt(ctx context.Context, ticket *limit.Ticket, j *job.Job) (again bool) {
	windowed := s.inWindows(ctx, j)
	if windowed && j.Windows != nil && j.Windows.Complete {
		return s.finishLong(ctx, j)
	}
	from := origin("job", j.Consumer)
	durable := s.cfg.Durable()
	var patience time.Duration
	waitCtx := ctx
	if durable {
		if !windowed && !j.Suspect { // the others give the slot back and wait outside
			patience = workerPatience
		}
		var cancel context.CancelFunc
		waitCtx, cancel = context.WithCancel(ctx)
		defer cancel()
		defer context.AfterFunc(s.work.Stopping(), cancel)()
	}
	if j.Windows != nil && j.Windows.Count > 0 {
		ticket.SetPriority(limit.Long)
	}
	wait := ticket.Wait
	if j.Suspect {
		wait = ticket.WaitAlone
	}
	waited, err := waitForSlot(waitCtx, wait)
	if durable {
		// During a clean stop a stored job stays as it is for the next start.
		if err != nil || !s.work.Enter() {
			return false
		}
		defer s.work.Leave()
	}
	defer ticket.Done()
	if err != nil {
		logFailure(from, err)
		s.fail(ctx, j, codeEngineError, err.Error())
		return false
	}

	j.Status = job.StatusRunning
	if j.StartedAt.IsZero() || !windowed {
		j.StartedAt = time.Now()
	}
	j.Attempts++
	// Stored before the call: the count must survive whatever the recording does.
	if !s.save(ctx, *j) {
		return false
	}
	attrs := append(from, waited...)
	if j.Attempts > 1 {
		attrs = append(attrs, "attempt", j.Attempts)
	}
	if windowed {
		return s.nextWindow(ctx, ticket, j, attrs)
	}
	audio, err := s.audioOf(ctx, j.Audio)
	if err != nil {
		slog.Error("job audio not read", append(from, "err", err)...)
		s.fail(ctx, j, codeEngineError, "the stored audio cannot be read")
		return false
	}
	out, err := s.transcribe(ctx, ticket, attrs, audio, j.Params, patience)
	switch {
	case err == nil:
		s.finish(ctx, j, &out, "")
	case s.interrupted(err):
		s.putBack(ctx, j)
	case durable && j.Suspect && engine.Unreachable(err):
		again, expired := s.waitForWorker(ctx, j, workerPatience)
		if expired {
			s.fail(ctx, j, codeEngineError, err.Error())
		}
		return again
	case durable && engine.Lost(err) && j.Attempts < maxAttempts:
		j.Status, j.Suspect, j.AwaySince = job.StatusQueued, true, time.Time{}
		return s.save(ctx, *j)
	case durable && engine.Lost(err):
		s.fail(ctx, j, codeGaveUp, fmt.Sprintf("gave up after %d attempts: %v", j.Attempts, err))
	default:
		s.fail(ctx, j, workerCode(err), err.Error())
	}
	return false
}

// inWindows says whether a job goes window by window: a recording from a stream that the
// worker can open itself. Without a shared folder it goes whole, inside the request.
func (s *Server) inWindows(ctx context.Context, j *job.Job) bool {
	if j.Windows != nil {
		return true
	}
	if !j.Audio.Raw || j.Whole {
		return false
	}
	_, err := s.audio.Link(ctx, j.Audio.Key)
	return err == nil
}

// interrupted says that a clean stop ended the call, not the recording: it ran out of
// time, or the worker was stopped as well.
func (s *Server) interrupted(err error) bool {
	return s.cfg.Durable() &&
		(errors.Is(err, context.Canceled) || engine.Lost(err) && s.work.Stopping().Err() != nil)
}

// putBack leaves the job for the next start without counting the attempt.
func (s *Server) putBack(ctx context.Context, j *job.Job) {
	j.Status, j.StartedAt = job.StatusQueued, time.Time{}
	j.Attempts--
	s.save(ctx, *j)
}

// waitForWorker puts a job back whose worker takes no connections, and waits outside the
// line until somebody answers there again. Inside a slot the job would keep others out: a
// suspect all of them. expired says that the worker was away for longer than limit.
func (s *Server) waitForWorker(ctx context.Context, j *job.Job, limit time.Duration) (again, expired bool) {
	s.putBack(ctx, j) // the worker never saw the audio, so this was no attempt
	if j.AwaySince.IsZero() {
		j.AwaySince = time.Now()
	}
	for pause := workerRetryPause; ; pause = min(2*pause, maxWorkerPause) {
		left := time.Until(j.AwaySince.Add(limit))
		if left <= 0 {
			return false, true
		}
		select {
		case <-time.After(min(pause, left)):
		case <-s.work.Stopping().Done():
			return false, false
		case <-ctx.Done():
			return false, false
		}
		if s.workerAnswers(ctx) {
			return true, false
		}
	}
}

// workerAnswers says whether anything takes connections at the address of the worker.
func (s *Server) workerAnswers(ctx context.Context) bool {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.cfg.WorkerURL+"/health", nil)
	if err != nil {
		return false
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return false
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return true
}

// workerCode names a failure of the engine for the client.
func workerCode(err error) string {
	var we *engine.WorkerError
	if errors.As(err, &we) {
		switch we.Code {
		case http.StatusBadRequest:
			return codeUnreadable
		case http.StatusRequestEntityTooLarge:
			return codeTooLong
		}
	}
	return codeEngineError
}

func (s *Server) audioOf(ctx context.Context, a job.Audio) (engine.AudioRef, error) {
	ref := engine.AudioRef{URL: a.URL, Path: a.Path}
	if a.Key == "" {
		return ref, nil
	}
	if link, err := s.audio.Link(ctx, a.Key); a.Raw && err == nil {
		return link, nil
	}
	err := retryStorage(ctx, func() (err error) {
		ref.Base64, err = s.inline(ctx, a)
		return err
	})
	return ref, err
}

// inline reads a recording into the text that goes inside a request to the worker.
func (s *Server) inline(ctx context.Context, a job.Audio) (string, error) {
	r, err := s.audio.Open(ctx, a.Key)
	if err != nil {
		return "", err
	}
	defer func() { _ = r.Close() }()
	var text strings.Builder
	if !a.Raw {
		text.Grow(int(a.Size))
		_, err = io.Copy(&text, r)
		return text.String(), err
	}
	text.Grow(base64.StdEncoding.EncodedLen(int(a.Size)))
	enc := base64.NewEncoder(base64.StdEncoding, &text)
	if _, err = io.Copy(enc, r); err == nil {
		err = enc.Close()
	}
	return text.String(), err
}

func (s *Server) fail(ctx context.Context, j *job.Job, code, problem string) {
	j.ErrorCode = code
	s.finish(ctx, j, nil, problem)
}

// finish stores the outcome and then deletes the audio, in this order: a job without an
// outcome still needs it. out is nil for a failed job.
func (s *Server) finish(ctx context.Context, j *job.Job, out *job.Result, problem string) {
	j.Status = job.StatusDone
	if out == nil {
		j.Status = job.StatusFailed
	}
	j.Result, j.Error, j.FinishedAt = out, clip(problem), time.Now()
	key := j.Audio.Key
	j.Audio = job.Audio{Key: key} // a URL can carry a signature
	j.Windows, j.Suspect = nil, false
	if !s.save(ctx, *j) {
		return
	}
	s.lastJob.Store(time.Now().UnixNano())
	s.deleteAudio(ctx, key)
}

// save stores the state of a job. When that fails, the store keeps the state before it,
// and the next start goes on from there.
func (s *Server) save(ctx context.Context, j job.Job) bool {
	err := retryStorage(ctx, func() error { return s.jobs.Put(context.WithoutCancel(ctx), j) })
	if err != nil {
		slog.Error("job not stored", append(origin("job", j.Consumer), "state", j.Status, "err", err)...)
	}
	return err == nil
}

// deleteAudio leaves a failure to the next start, which removes audio without a job.
func (s *Server) deleteAudio(ctx context.Context, key string) {
	if key == "" {
		return
	}
	if err := s.audio.Delete(context.WithoutCancel(ctx), key); err != nil {
		slog.Error("audio not deleted", "err", err)
	}
}

func retryStorage(ctx context.Context, do func() error) error {
	for i := 1; ; i++ {
		err := do()
		if err == nil || errors.Is(err, store.ErrNotFound) || i == storageAttempts {
			return err
		}
		select {
		case <-time.After(storageRetryPause):
		case <-ctx.Done():
			return err
		}
	}
}
