package tgbot

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"
)

// timing holds every wait of the bot; tests shrink them.
type timing struct {
	longPoll     time.Duration // how long Telegram holds an empty getUpdates
	backoffMin   time.Duration // after a failed getUpdates, doubled up to backoffMax
	backoffMax   time.Duration
	retryBase    time.Duration // between attempts of one Telegram call, doubled
	typingEvery  time.Duration // Telegram shows "typing" for 5 s
	jobPoll      time.Duration // between job status requests
	sttOutage    time.Duration // how long go-stt may be unreachable, e.g. restarting
	confirmLimit time.Duration // for the last offset at shutdown
	drain        time.Duration // for running work at shutdown
	grace        time.Duration // for clean-up messages after that
}

// At shutdown the bot needs at most confirmLimit + drain + 2×grace (status message,
// then reply): 9 s, under the 10 s Docker gives a container.
var defaultTiming = timing{
	longPoll:     50 * time.Second,
	backoffMin:   time.Second,
	backoffMax:   30 * time.Second,
	retryBase:    time.Second,
	typingEvery:  4 * time.Second,
	jobPoll:      time.Second,
	sttOutage:    time.Minute,
	confirmLimit: time.Second,
	drain:        4 * time.Second,
	grace:        2 * time.Second,
}

const sendAttempts = 3

var errJobFailed = errors.New("stt: job failed")

type Bot struct {
	cfg      Config
	log      *slog.Logger
	tg       *telegram
	stt      *sttClient
	allowed  map[int64]bool
	refusals *refusals
	now      func() time.Time
	timing   timing
}

func New(cfg Config, log *slog.Logger) *Bot { return newBot(cfg, log, telegramAPI) }

// newBot lets tests put a fake server in place of Telegram. The address is not a
// setting: a wrong value would send the token to somebody else's server.
func newBot(cfg Config, log *slog.Logger, apiBase string) *Bot {
	allowed := make(map[int64]bool, len(cfg.AllowedChats))
	for _, id := range cfg.AllowedChats {
		allowed[id] = true
	}
	return &Bot{
		cfg:      cfg,
		log:      log,
		tg:       newTelegram(apiBase, cfg.Token),
		stt:      newSTT(cfg.STTURL, cfg.STTToken),
		allowed:  allowed,
		refusals: newRefusals(),
		now:      time.Now,
		timing:   defaultTiming,
	}
}

// Run serves messages until ctx is cancelled, then finishes or gives up the running
// ones. It returns an error only when Telegram rejects the token.
func (b *Bot) Run(ctx context.Context) error {
	if len(b.allowed) == 0 {
		b.log.Warn("TGBOT_ALLOWED_CHATS is empty: every chat will be refused")
	}
	b.log.Info("bot started", "allowed_chats", len(b.allowed), "workers", b.cfg.Workers)

	// Work outlives ctx: it gets the drain time first and is cancelled after that.
	work, stopWork := context.WithCancel(context.WithoutCancel(ctx))
	defer stopWork()
	inbox := make(chan *message)
	var workers sync.WaitGroup
	for range b.cfg.Workers {
		workers.Go(func() {
			for m := range inbox {
				b.handle(work, m)
			}
		})
	}

	offset, err := b.poll(ctx, inbox)
	close(inbox)
	b.log.Info("bot stopping")
	if err == nil {
		b.confirm(offset)
	}
	drained := make(chan struct{})
	go func() {
		workers.Wait()
		close(drained)
	}()
	select {
	case <-drained:
	case <-time.After(b.timing.drain):
		stopWork()
		<-drained
	}
	b.log.Info("bot stopped")
	return err
}

// poll receives updates and hands them out until ctx is cancelled. It returns the
// offset after the last update handed out: the ones after it stay with Telegram.
func (b *Bot) poll(ctx context.Context, inbox chan<- *message) (int64, error) {
	var offset int64
	backoff := b.timing.backoffMin
	for ctx.Err() == nil {
		updates, err := b.tg.getUpdates(ctx, offset, b.timing.longPoll, 100)
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			wait := backoff
			if ce := asCallError(err); ce != nil {
				switch ce.code {
				case http.StatusUnauthorized, http.StatusNotFound:
					return offset, fmt.Errorf("telegram rejected the bot token: %w", err)
				case http.StatusConflict:
					b.log.Warn("another bot instance or a webhook uses this token")
					wait = b.timing.backoffMax
				}
				wait = max(wait, ce.retryAfter)
			}
			b.log.Warn("getUpdates failed", "err", err, "retry_in", wait)
			sleep(ctx, wait)
			backoff = min(backoff*2, b.timing.backoffMax)
			continue
		}
		backoff = b.timing.backoffMin
		for _, u := range updates {
			if !b.dispatch(ctx, u, inbox) {
				return offset, nil
			}
			offset = u.ID + 1
		}
	}
	return offset, nil
}

// confirm tells Telegram which updates were taken, so a restart does not repeat them.
// The poll that would normally do it has been cancelled.
func (b *Bot) confirm(offset int64) {
	if offset == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), b.timing.confirmLimit)
	defer cancel()
	if _, err := b.tg.getUpdates(ctx, offset, 0, 1); err != nil {
		b.log.Warn("last updates not confirmed, they may repeat after a restart", "err", err)
	}
}

// dispatch applies the access rules and gives the message to a worker. With all
// workers busy it waits, and further messages wait at Telegram. It returns false
// when ctx ended before the message was taken.
func (b *Bot) dispatch(ctx context.Context, u update, inbox chan<- *message) bool {
	m := u.Message
	if m == nil || m.Chat.Type != "private" {
		return true
	}
	if !b.allowed[m.Chat.ID] {
		if b.refusals.due(m.Chat.ID, b.now()) {
			_, err := b.tg.sendMessage(ctx, m.Chat.ID, fmt.Sprintf(textRefusal, m.Chat.ID), 0, false)
			b.log.Info("chat refused", "reply_sent", err == nil)
		}
		return true
	}
	select {
	case inbox <- m:
		return true
	case <-ctx.Done():
		return false
	}
}

// result is what came out of one recording. Everything except reply may be logged.
type result struct {
	reply      string
	outcome    string
	correction string
	chars      int
	bytes      int
	resent     bool
	err        error
}

// handle answers one message from an allowed chat.
func (b *Bot) handle(ctx context.Context, m *message) {
	start := time.Now()
	rec, kind := m.recording()
	var r result
	switch {
	case rec == nil:
		r = result{reply: textHelp, outcome: "not_audio"}
	case rec.Size > maxFileBytes:
		r = result{reply: textTooBig, outcome: "too_big"}
	case b.tooLong(rec):
		r = result{reply: tooLongText(b.cfg.MaxAudio), outcome: "too_long"}
	default:
		r = b.transcribe(ctx, m, rec)
	}

	parts, sendErr := b.reply(ctx, m, r.reply)
	attrs := []any{"outcome", r.outcome, "reply_sent", sendErr == nil, "parts", parts,
		"ms", time.Since(start).Milliseconds()}
	if rec != nil {
		attrs = append(attrs, "kind", kind, "audio_s", rec.Duration, "bytes", r.bytes,
			"chars", r.chars, "correction", r.correction, "resent", r.resent)
	}
	// Errors here are callError or fixed texts, so they are safe to log.
	if r.err != nil {
		attrs = append(attrs, "err", r.err)
	}
	if sendErr != nil {
		attrs = append(attrs, "send_err", sendErr)
	}
	b.log.Info("message handled", attrs...)
}

func (b *Bot) tooLong(rec *media) bool {
	return b.cfg.MaxAudio > 0 && rec.Duration > int64(b.cfg.MaxAudio/time.Second)
}

// transcribe turns a recording into the text of the reply. The status message is
// gone by the time it returns, whatever happened.
func (b *Bot) transcribe(ctx context.Context, m *message, rec *media) (r result) {
	hideStatus := b.showStatus(ctx, m)
	defer hideStatus()
	defer func() {
		// The value and the stack stay out of the log: they may hold private data.
		if recover() != nil {
			r = result{reply: textFailed, outcome: "panic"}
		}
	}()

	audio, err := b.fetch(ctx, rec)
	if err != nil {
		return failure(ctx, err, result{})
	}
	r.bytes = len(audio)
	job, resent, err := b.recognise(ctx, jobRequest(audio, b.cfg.Language))
	r.resent = resent
	if err != nil {
		return failure(ctx, err, r)
	}

	r.correction = knownCorrection(job.Correction.Status)
	switch {
	case strings.TrimSpace(job.Text) == "":
		r.reply, r.outcome = textNoSpeech, "no_speech"
	case r.correction == "done" && strings.TrimSpace(job.CorrectedText) != "":
		r.reply, r.outcome = job.CorrectedText, "corrected"
		r.chars = len([]rune(r.reply))
	default:
		r.reply, r.outcome = job.Text+"\n\n"+textUncorrected, "uncorrected"
		r.chars = len([]rune(job.Text))
	}
	return r
}

// failure picks the reply for an error.
func failure(ctx context.Context, err error, r result) result {
	r.err = err
	ce := asCallError(err)
	switch {
	case ctx.Err() != nil:
		r.reply, r.outcome = textRestart, "shutdown"
	case ce != nil && ce.tooBig:
		r.reply, r.outcome = textTooBig, "too_big"
	case errors.Is(err, errBusy):
		r.reply, r.outcome = textBusy, "busy"
	case errors.Is(err, context.DeadlineExceeded):
		r.reply, r.outcome = textTimeout, "timeout"
	case ce != nil && strings.HasPrefix(ce.op, "stt ") && ce.code == http.StatusUnauthorized:
		// Not retried: a wrong token stays wrong until somebody changes the setting.
		r.reply, r.outcome = textFailed, "stt_unauthorized"
	default:
		r.reply, r.outcome = textFailed, "failed"
	}
	return r
}

// knownCorrection keeps an unexpected value from the service out of the log.
func knownCorrection(status string) string {
	switch status {
	case "done", "failed", "unavailable", "skipped":
		return status
	case "":
		return "none"
	default:
		return "unknown"
	}
}

// fetch downloads the recording into memory.
func (b *Bot) fetch(ctx context.Context, rec *media) ([]byte, error) {
	var file remoteFile
	err := retry(ctx, sendAttempts, b.timing.retryBase, func() (err error) {
		file, err = b.tg.getFile(ctx, rec.FileID)
		return err
	})
	if err != nil {
		return nil, err
	}
	if file.Size > maxFileBytes {
		return nil, &callError{op: "telegram getFile", kind: kindHTTP, code: http.StatusRequestEntityTooLarge, tooBig: true}
	}
	var audio []byte
	err = retry(ctx, sendAttempts, b.timing.retryBase, func() (err error) {
		audio, err = b.tg.download(ctx, file.Path, maxFileBytes)
		return err
	})
	return audio, err
}

// recognise runs one job to its end. A job lost in a go-stt restart is sent again once.
func (b *Bot) recognise(ctx context.Context, body []byte) (job sttJob, resent bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, b.cfg.JobTimeout)
	defer cancel()
	for {
		job, err = b.runJob(ctx, body)
		if errors.Is(err, errJobGone) && !resent {
			resent = true
			continue
		}
		if err != nil && ctx.Err() != nil {
			err = ctx.Err()
		}
		return job, resent, err
	}
}

func (b *Bot) runJob(ctx context.Context, body []byte) (sttJob, error) {
	id, err := b.submit(ctx, body)
	if err != nil {
		return sttJob{}, err
	}
	lastAnswer := time.Now()
	for sleep(ctx, b.timing.jobPoll) {
		job, err := b.stt.job(ctx, id)
		if err != nil {
			if isRetryable(err) && time.Since(lastAnswer) < b.timing.sttOutage {
				continue
			}
			return sttJob{}, err
		}
		lastAnswer = time.Now()
		switch job.Status {
		case "done":
			return job, nil
		case "failed":
			return sttJob{}, errJobFailed
		}
	}
	return sttJob{}, ctx.Err()
}

// submit waits out a go-stt restart. Only a failed connection is repeated: after any
// other error the job may already be in the queue.
func (b *Bot) submit(ctx context.Context, body []byte) (string, error) {
	start := time.Now()
	for {
		id, err := b.stt.submit(ctx, body)
		if ce := asCallError(err); ce == nil || ce.kind != kindConnection || time.Since(start) >= b.timing.sttOutage {
			return id, err
		}
		if !sleep(ctx, b.timing.jobPoll) {
			return "", ctx.Err()
		}
	}
}

// showStatus puts up the temporary message and keeps "typing" on. The returned
// function takes both down and waits until that is done. All of it is best effort.
func (b *Bot) showStatus(ctx context.Context, m *message) (hide func()) {
	typing, stopTyping := context.WithCancel(ctx)
	gone := make(chan struct{})
	go func() {
		defer close(gone)
		// Not cancelled halfway: a message sent but not reported could not be deleted.
		sendCtx, cancel := b.graceful(ctx)
		defer cancel()
		id, err := b.tg.sendMessage(sendCtx, m.Chat.ID, textStatus, m.ID, true)
		if err != nil {
			b.log.Warn("status message not sent", "err", err)
		}
		for typing.Err() == nil {
			_ = b.tg.sendTyping(typing, m.Chat.ID)
			sleep(typing, b.timing.typingEvery)
		}
		if id == 0 {
			return
		}
		err = retry(sendCtx, sendAttempts, b.timing.retryBase, func() error {
			return b.tg.deleteMessage(sendCtx, m.Chat.ID, id)
		})
		if err != nil {
			b.log.Warn("status message not deleted", "err", err)
		}
	}()
	return func() {
		stopTyping()
		<-gone
	}
}

// reply sends text in as many messages as it needs; the first answers m.
func (b *Bot) reply(ctx context.Context, m *message, text string) (parts int, err error) {
	ctx, cancel := b.graceful(ctx)
	defer cancel()
	replyTo := m.ID
	for _, part := range splitMessage(text, maxMessage) {
		err = retry(ctx, sendAttempts, b.timing.retryBase, func() error {
			_, err := b.tg.sendMessage(ctx, m.Chat.ID, part, replyTo, false)
			return err
		})
		if err != nil {
			return parts, err
		}
		parts++
		replyTo = 0
	}
	return parts, nil
}

// graceful returns a context that outlives the end of ctx by the grace time.
func (b *Bot) graceful(ctx context.Context) (context.Context, context.CancelFunc) {
	out, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(ctx, func() {
		sleep(out, b.timing.grace)
		cancel()
	})
	return out, func() {
		stop()
		cancel()
	}
}
