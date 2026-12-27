package api

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/selivanov-tech/go-stt/internal/job"
	"github.com/selivanov-tech/go-stt/internal/limit"
)

// pollGrace is how long a stopping service without a durable store goes on answering
// polls after its last job: the text of that job ends with the process.
const pollGrace = 2 * time.Second

const maxSweepInterval = time.Minute

// Recover queues the unfinished jobs of a durable store again, clears what earlier
// processes left behind, and keeps removing finished jobs that are too old. Call it one
// time, before the server takes requests: it treats audio without a job as garbage.
func (s *Server) Recover(ctx context.Context) error {
	unfinished, err := s.jobs.Unfinished(ctx)
	if err != nil {
		return err
	}
	var ids []string
	needed := make(map[string]bool)
	for _, j := range unfinished {
		recognized := j.Windows != nil && j.Windows.Complete // only its correction is left
		if j.Attempts >= maxAttempts && !recognized {
			s.fail(ctx, &j, codeGaveUp, fmt.Sprintf("gave up after %d attempts: the service ended during the last one", j.Attempts))
			continue
		}
		if j.Status == job.StatusRunning {
			j.Status = job.StatusQueued
			j.Suspect = j.Suspect || j.Attempts > 0 // it was at work when the service ended
			if err := s.jobs.Put(ctx, j); err != nil {
				return err
			}
		}
		needed[j.Audio.Key] = true
		// They were admitted before, so they take places even beyond the bound.
		s.tickets.Store(j.ID, s.gate.Reserve(limit.Low))
		ids = append(ids, j.ID)
	}

	keys, err := s.audio.Keys(ctx)
	if err != nil {
		return err
	}
	orphans := 0
	for _, key := range keys {
		if !needed[key] {
			s.deleteAudio(ctx, key)
			orphans++
		}
	}
	expired := s.sweep(ctx)
	slog.Info("jobs recovered", "queued", len(ids), "given_up", len(unfinished)-len(ids),
		"expired", expired, "audio_removed", orphans)

	go func() { // the queue may be shorter than the list
		for _, id := range ids {
			if s.queue.Submit(id) != nil {
				return // stopping: the job stays in the store
			}
		}
	}()
	go func() {
		for {
			select {
			case <-time.After(min(s.cfg.JobTTL, maxSweepInterval)):
				s.sweep(ctx)
			case <-s.work.Stopping().Done():
				return
			}
		}
	}()
	return nil
}

// sweep removes the jobs that finished more than JobTTL ago. Nothing writes a finished
// job again, so it never meets a job at work.
func (s *Server) sweep(ctx context.Context) int {
	gone, err := s.jobs.DeleteFinished(ctx, time.Now().Add(-s.cfg.JobTTL))
	if err != nil {
		slog.Error("finished jobs not removed", "err", err)
	}
	for _, id := range gone {
		s.deleteAudio(ctx, id) // normally gone since the job finished
	}
	return len(gone)
}

// Drain is a clean stop. It refuses new work and lets the running work finish: the sync
// requests, the running jobs and, without a durable store, the waiting jobs too. Close
// to the deadline of ctx it cuts off what is left; stored jobs then stay queued for the
// next start. Polls are answered all along, so keep the port open until it returns.
func (s *Server) Drain(ctx context.Context) {
	// The end of the time is for storing states and sending answers.
	workCtx, endCtx := ctx, ctx
	if deadline, ok := ctx.Deadline(); ok {
		reserve := min(2*time.Second, time.Until(deadline)/5)
		var cancelWork, cancelEnd context.CancelFunc
		workCtx, cancelWork = context.WithDeadline(ctx, deadline.Add(-reserve))
		defer cancelWork()
		endCtx, cancelEnd = context.WithDeadline(ctx, deadline.Add(-reserve/2))
		defer cancelEnd()
	}

	slog.Info("finishing the work", "requests_and_jobs", s.work.Stop())
	select {
	case <-s.work.Idle():
		if !s.cfg.Durable() {
			s.lastPolls(workCtx)
		}
	case <-workCtx.Done():
		slog.Warn("out of time, the rest of the work is cut off")
	}
	s.cutOff()
	_ = s.queue.Shutdown(endCtx)
	select {
	case <-s.work.Idle():
	case <-endCtx.Done():
	}
}

func (s *Server) lastPolls(ctx context.Context) {
	last := s.lastJob.Load()
	if last == 0 {
		return
	}
	select {
	case <-time.After(time.Until(time.Unix(0, last).Add(pollGrace))):
	case <-ctx.Done():
	}
}
