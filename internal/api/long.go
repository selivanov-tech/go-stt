package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"
	"unicode/utf8"

	"github.com/selivanov-tech/go-stt/internal/correct"
	"github.com/selivanov-tech/go-stt/internal/engine"
	"github.com/selivanov-tech/go-stt/internal/job"
	"github.com/selivanov-tech/go-stt/internal/join"
	"github.com/selivanov-tech/go-stt/internal/limit"
)

// A recording sent as a stream is recognized in windows, one per slot. After each one the
// job is stored with the words so far, so a stop, a release or a crash costs one window.
// A recording that ends in its first window needs nothing else: only a longer one is
// measured, and only its later windows wait in the line for long ones.

// errShortWindow: the worker heard less than there is. A text with a hole is not a result,
// so this is a failure like any other.
var errShortWindow = errors.New("the window is shorter than the recording")

// nextWindow does one piece of a long recording in the slot of the ticket: a window, or
// the measurement after the first one.
func (s *Server) nextWindow(ctx context.Context, ticket *limit.Ticket, j *job.Job, attrs []any) (again bool) {
	w := j.Windows
	if w == nil {
		w = &job.Windows{LengthS: float64(s.cfg.WindowSeconds), OverlapS: float64(s.cfg.OverlapSeconds)}
	}
	begin := time.Now()
	eng, ok := s.engineFor(j.Params.Engine).(engine.Windowed)
	link, err := s.audio.Link(ctx, j.Audio.Key)
	switch {
	case err != nil:
	case !ok:
		err = engine.ErrNoWindows
	case w.Count > 0 && w.TotalS == 0:
		attrs = append(attrs, "step", "measure")
		err = s.measure(ctx, eng, link.Path, w)
	default:
		attrs = append(attrs, "window", w.Count+1)
		var more []any
		more, err = s.window(ctx, eng, link.Path, j.Params, w)
		attrs = append(attrs, more...)
	}
	ticket.Done()
	attrs = append(attrs, "engine_ms", time.Since(begin).Milliseconds())
	if err != nil {
		return s.windowFailed(ctx, j, attrs, err)
	}
	slog.Info("transcription", append(attrs, "state", "running", "done_s", int(w.DoneS), "total_s", int(w.TotalS))...)
	if w.TotalS > float64(s.cfg.MaxJobSeconds) {
		s.tooLong(ctx, j)
		return false
	}

	j.Windows, j.Attempts, j.Suspect, j.AwaySince = w, 0, false, time.Time{}
	key := j.Audio.Key
	if w.Complete {
		j.Audio = job.Audio{} // the recording is not needed any more, the correction works on the text
	}
	if !s.saveInTheEnd(ctx, *j) {
		return false
	}
	if w.Complete {
		s.deleteAudio(ctx, key)
	}
	return true
}

func (s *Server) measure(ctx context.Context, eng engine.Windowed, path string, w *job.Windows) error {
	return s.callWorker(ctx, s.cfg.WindowTimeout, 0, func(ctx context.Context) error {
		length, seek, err := eng.Length(ctx, path)
		if err == nil {
			w.TotalS, w.Seek = max(length, w.DoneS), seek
		}
		return err
	})
}

// window recognizes the next window and joins its words to the ones before. It changes w
// only when everything went well.
func (s *Server) window(ctx context.Context, eng engine.Windowed, path string, p job.Params, w *job.Windows) (attrs []any, err error) {
	from := 0.0
	if w.Count > 0 {
		from = max(0, w.DoneS-w.OverlapS)
	}
	end := float64(s.cfg.MaxJobSeconds) // the worker refuses a window that ends after its cap
	if w.TotalS > 0 {
		end = w.TotalS
	}
	length := min(w.LengthS, end-from)
	var res engine.WindowResult
	err = s.callWorker(ctx, s.cfg.WindowTimeout, 0, func(ctx context.Context) (err error) {
		res, err = eng.Window(ctx, path, engine.Options{Language: p.Language, Model: p.Model},
			engine.Window{OffsetS: from, DurationS: length, Seek: w.Seek})
		return err
	})
	attrs = []any{"at_s", int(from)}
	if err != nil {
		return attrs, err
	}
	done := from + min(res.AudioS, length)
	switch {
	case !res.End && done <= w.DoneS:
		return attrs, errShortWindow // no step forward: the next window would be this one again
	case res.End && done < w.TotalS-w.OverlapS:
		return attrs, errShortWindow
	}

	words, dropped := join.Clean(res.Words, from, from+length)
	if w.Count == 0 {
		w.Words = words
	} else {
		var seam int
		w.Words, seam = join.Append(w.Words, words, from, w.DoneS)
		if seam > 0 && seam < len(w.Words) {
			w.Seams = append(w.Seams, seam)
		}
	}
	w.DoneS = max(done, w.DoneS)
	w.Count++
	w.Complete = res.End || w.TotalS > 0 && w.DoneS >= w.TotalS-0.05
	w.Engine, w.Model, w.DetectedLanguage = res.Engine, res.Model, res.DetectedLanguage
	w.LatencyMS += res.LatencyMS
	attrs = append(attrs, "words", len(words))
	if dropped > 0 {
		attrs = append(attrs, "words_without_time", dropped)
	}
	return attrs, nil
}

// windowFailed decides whether the window is tried again. The error text for the client is
// made here: the worker's own may name paths.
func (s *Server) windowFailed(ctx context.Context, j *job.Job, attrs []any, err error) (again bool) {
	var we *engine.WorkerError
	code := 0
	if errors.As(err, &we) {
		code = we.Code
	}
	if engine.Unreachable(err) {
		slog.Warn("transcription", append(attrs, "state", "waiting", "reason", failureKind(err))...)
		again, expired := s.waitForWorker(ctx, j, s.cfg.WorkerWait)
		if expired {
			logFailure(origin("job", j.Consumer), err)
			s.fail(ctx, j, codeWorkerAway, fmt.Sprintf("the recognizer could not be reached for %v", s.cfg.WorkerWait))
		}
		return again
	}
	j.AwaySince = time.Time{}
	logFailure(attrs, err)
	switch {
	case s.interrupted(err):
		s.putBack(ctx, j)
		return false
	case errors.Is(err, engine.ErrNoWindows) && j.Windows == nil:
		// The engine takes a recording only as a whole, up to the worker's own limit.
		j.Whole = true
		j.Attempts--
		return s.save(ctx, *j)
	case code == http.StatusRequestEntityTooLarge:
		s.tooLong(ctx, j)
		return false
	case code == http.StatusBadRequest:
		s.fail(ctx, j, codeUnreadable, "the recording cannot be read")
		return false
	case code == http.StatusUnprocessableEntity,
		errors.Is(err, engine.ErrNoWindows), errors.Is(err, engine.ErrOldWorker):
		s.fail(ctx, j, codeEngineError, "the recognizer failed: "+failureKind(err)) // the same next time
		return false
	case j.Attempts >= maxAttempts:
		s.fail(ctx, j, codeGaveUp, fmt.Sprintf("gave up after %d attempts: %s", j.Attempts, failureKind(err)))
		return false
	}
	// A window that broke the connection may have killed the worker, and with it the
	// windows beside it. Nobody knows which one did it, so each of them goes on alone.
	j.Suspect = j.Suspect || engine.Lost(err)
	if !s.save(ctx, *j) {
		return false
	}
	select {
	case <-time.After(workerRetryPause):
		return true
	case <-s.work.Stopping().Done():
	case <-ctx.Done():
	}
	return false
}

func (s *Server) tooLong(ctx context.Context, j *job.Job) {
	j.LimitS = s.cfg.MaxJobSeconds
	s.fail(ctx, j, codeTooLong, fmt.Sprintf("the recording is longer than %d seconds", j.LimitS))
}

// saveInTheEnd stores finished work, however long the disk is full: without it the window
// would have to be recognized again. A clean stop ends the wait.
func (s *Server) saveInTheEnd(ctx context.Context, j job.Job) bool {
	for pause := storageRetryPause; !s.save(ctx, j); pause = min(2*pause, 30*time.Second) {
		select {
		case <-time.After(pause):
		case <-s.work.Stopping().Done():
			return false
		case <-ctx.Done():
			return false
		}
	}
	return true
}

// finishLong makes the text of the words and corrects it. It needs no slot. The parts that
// are corrected are stored one by one, so a stop or a crash costs only the running ones.
func (s *Server) finishLong(ctx context.Context, j *job.Job) (again bool) {
	if !s.work.Enter() {
		return false
	}
	defer s.work.Leave()
	w := j.Windows
	text, seams := join.Text(w.Words, w.Seams)
	out := job.Result{Result: engine.Result{
		Text: text, Engine: w.Engine, Model: w.Model, LatencyMS: w.LatencyMS, DetectedLanguage: w.DetectedLanguage,
		AudioDurationS: max(w.TotalS, w.DoneS), Segments: join.Segments(w.Words),
	}}
	attrs := append(origin("job", j.Consumer), "windows", w.Count, "state", "done",
		"audio_s", out.AudioDurationS, "chars", utf8.RuneCountInString(text))
	if j.Params.Correct {
		c, skip := s.corrector.Skip(text)
		j.Attempts++
		switch {
		case skip:
		case j.Attempts > maxAttempts:
			// The service ended under this correction again and again. The text is there.
			c = correct.Outcome{Info: correct.Info{Status: correct.StatusFailed}, Failure: "gave_up"}
		default:
			if !s.save(ctx, *j) {
				return false
			}
			started := time.Now()
			if w.Parts == nil {
				w.Parts = correct.Split(text, seams)
			}
			stored := func() {
				j.Attempts = 1 // a step forward
				s.save(ctx, *j)
			}
			if !s.corrector.Fix(ctx, s.work.Stopping().Done(), w.Parts, stored) {
				s.putBack(ctx, j) // a clean stop: the next start corrects the rest
				return false
			}
			c = s.corrector.Outcome(w.Parts, time.Since(started))
		}
		out.CorrectedText, out.Correction = c.Text, &c.Info
		attrs = append(attrs, "correction", c.Info.Status, "correction_ms", c.Info.LatencyMS,
			"parts", c.Info.PartsTotal, "parts_failed", c.Info.PartsFailed)
		if c.Failure != "" {
			attrs = append(attrs, "correction_reason", c.Failure)
		}
		if c.Info.CostUSD != nil {
			attrs = append(attrs, "cost_usd", *c.Info.CostUSD)
		}
	}
	slog.Info("transcription", attrs...)
	s.finish(ctx, j, &out, "")
	return false
}
