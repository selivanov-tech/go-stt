package tgbot

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

// timing holds every wait of the bot; tests shrink them.
type timing struct {
	longPoll      time.Duration // how long Telegram holds an empty getUpdates
	backoffMin    time.Duration // after a failed getUpdates, doubled up to backoffMax
	backoffMax    time.Duration
	retryBase     time.Duration   // between attempts of one Telegram call, doubled up to pauseMax
	pauseMax      time.Duration   // the same for giving go-stt a recording, which starts at jobPoll
	floodPause    time.Duration   // the most to wait before asking again, whatever a 429 says
	tgOutage      time.Duration   // how long Telegram may fail to give a file or to delete a message
	replyLimit    time.Duration   // how long one reply may take, failures included
	unsurePauses  []time.Duration // after a message that may have arrived; no more attempts than these and one
	typingEvery   time.Duration   // Telegram shows "typing" for 5 s
	progressEvery time.Duration   // between edits of the status message, at least
	pollPause     time.Duration   // between getUpdates calls while some work is unfinished
	jobPoll       time.Duration   // between job status requests; longer after a minute
	sttOutage     time.Duration   // how long go-stt may be stopping, down or starting
	confirmLimit  time.Duration   // for one confirmation at shutdown
	grace         time.Duration   // for clean-up messages after the drain time or a failed download
}

// pollPause must stay above 0.5 s: for the same offset repeated sooner Telegram
// returns one update only. confirmLimit must stay above 3 s: Telegram may hold a
// repeated offset that long. unsurePauses with their attempts must fit into replyLimit and
// reach far into it: short ones would be over before a short outage is. At shutdown the
// bot needs at most Config.DrainTimeout + 2×grace (status message, then reply) +
// confirmLimit.
var defaultTiming = timing{
	longPoll:      50 * time.Second,
	backoffMin:    time.Second,
	backoffMax:    30 * time.Second,
	retryBase:     time.Second,
	pauseMax:      10 * time.Second,
	floodPause:    time.Minute,
	tgOutage:      5 * time.Minute,
	replyLimit:    6 * time.Minute,
	unsurePauses:  []time.Duration{5 * time.Second, 40 * time.Second, 3 * time.Minute},
	typingEvery:   4 * time.Second,
	progressEvery: 15 * time.Second,
	pollPause:     time.Second,
	jobPoll:       time.Second,
	sttOutage:     5 * time.Minute,
	confirmLimit:  5 * time.Second,
	grace:         2 * time.Second,
}

type Bot struct {
	cfg      Config
	log      *slog.Logger
	tg       *telegram
	stt      *sttClient
	allowed  map[int64]bool
	refusals *refusals
	presses  *presses
	answered *answered
	now      func() time.Time
	timing   timing

	window *window
	queue  *queue
	tasks  sync.WaitGroup // every goroutine that may still talk to Telegram
	// Set before the drain: from then on a temporary failure is left for the next start.
	stopping atomic.Bool

	// Only the goroutine of Run uses these.
	confirmed int64 // the last offset Telegram has accepted
	lastTask  int
}

func New(cfg Config, log *slog.Logger) *Bot {
	if cfg.LocalAPIURL != "" {
		return newBot(cfg, log, cfg.LocalAPIURL)
	}
	return newBot(cfg, log, telegramAPI)
}

// newBot lets tests put a fake server in place of api.telegram.org. That address is not
// a setting: a wrong value would send the token to somebody else's server.
func newBot(cfg Config, log *slog.Logger, apiBase string) *Bot {
	allowed := make(map[int64]bool, len(cfg.AllowedChats))
	for _, id := range cfg.AllowedChats {
		allowed[id] = true
	}
	tg := newTelegram(apiBase, cfg.Token)
	if cfg.LocalAPIURL != "" {
		tg.client, tg.files = newLocalHTTPClient(), cfg.LocalAPIDir
	}
	return &Bot{
		cfg:      cfg,
		log:      log,
		tg:       tg,
		stt:      newSTT(cfg.STTURL, cfg.STTToken),
		allowed:  allowed,
		refusals: newRefusals(),
		presses:  newPresses(),
		answered: newAnswered(cfg.StateDir, cfg.Token, log),
		now:      time.Now,
		timing:   defaultTiming,
	}
}

// Run serves messages until ctx is cancelled, then finishes what it has accepted. What
// it cannot finish in time stays unconfirmed, so the next start gets it from Telegram
// again. Run returns an error only when Telegram rejects the token or its address is refused.
func (b *Bot) Run(ctx context.Context) error {
	if len(b.allowed) == 0 {
		b.log.Warn("TGBOT_ALLOWED_CHATS is empty: every chat will be refused")
	}
	if b.cfg.Workers == 1 {
		b.log.Warn("TGBOT_WORKERS is 1: short recordings wait for long ones")
	}
	b.log.Info("bot started", "allowed_chats", len(b.allowed), "workers", b.cfg.Workers)
	b.answered.load(b.now())

	// Work outlives ctx: it gets the drain time first and is cancelled after that.
	work, stopWork := context.WithCancel(context.WithoutCancel(ctx))
	defer stopWork()
	b.window = newWindow()
	b.queue = newQueue(b.cfg.Workers, b.cfg.QueuePerChat, b.cfg.QueueTotal, func(t *task) {
		b.spawn(t, func() { b.handle(work, t) })
	})

	sweepCtx, stopSweep := context.WithCancel(ctx)
	defer stopSweep()
	if b.tg.files != "" {
		b.tasks.Go(func() { b.sweep(sweepCtx) })
	}

	err := b.poll(ctx, work)
	stopSweep() // ctx is still alive when Telegram has rejected the token
	b.stopping.Store(true)
	_, unfinished := b.window.count()
	b.log.Info("bot stopping", "unfinished", unfinished)
	if err == nil { // without a token no answer can be sent and nothing confirmed
		b.drain()
	}
	waiting := b.queue.close()
	stopWork()
	for _, t := range waiting {
		b.spawn(t, func() { b.dropNotice(work, t) })
	}
	b.tasks.Wait()
	if err == nil {
		b.confirm(context.Background())
	}
	_, unfinished = b.window.count()
	b.log.Info("bot stopped", "left_for_next_start", unfinished)
	return err
}

// sweep clears away files that a crash left on the disk of the local Bot API server, at
// the start and then every hour.
func (b *Bot) sweep(ctx context.Context) {
	for {
		removed, failed := b.tg.sweep(b.now())
		if removed+failed > 0 {
			b.log.Warn("files left on the disk of the Bot API server", "removed", removed, "not_removed", failed)
		}
		if !sleep(ctx, leftoverAge) {
			return
		}
	}
}

// poll receives updates until ctx is cancelled. It never waits for the work itself.
func (b *Bot) poll(ctx, work context.Context) error {
	backoff := b.timing.backoffMin
	// The first call only looks at what is pending. That can be work accepted before a
	// restart, so the queue limits do not apply until a call brings nothing new.
	first, catchingUp, wasFull := true, true, false
	for ctx.Err() == nil {
		offset := b.window.offset()
		held, _ := b.window.count()
		hold := b.timing.longPoll
		if first || held > 0 {
			hold = 0
		}
		updates, err := b.tg.getUpdates(ctx, offset, hold, maxWindow)
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			wait := backoff
			if ce := asCallError(err); ce != nil {
				if ce.kind == kindAddress {
					return fmt.Errorf("the Bot API server must be on this machine or in a private network: %w", err)
				}
				switch ce.code {
				case http.StatusUnauthorized, http.StatusNotFound:
					return fmt.Errorf("telegram rejected the bot token: %w", err)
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
		b.confirmed = offset
		if first {
			// The same number at every start in a row means that one of them ends the
			// process each time.
			b.log.Info("updates pending at start", "count", len(updates))
			first = false
		}
		fresh, answered := 0, 0
		for _, u := range updates {
			if s := b.window.add(u.ID); s != nil {
				fresh++
				switch {
				case b.answered.has(b.answered.keyOf(u)):
					answered++
					b.window.finish(s)
				case u.Press != nil:
					b.takePress(work, u.Press, s)
				default:
					b.take(work, u.Message, s, catchingUp)
				}
			}
		}
		if answered > 0 {
			b.log.Info("updates answered before the restart", "count", answered)
		}
		catchingUp = catchingUp && fresh > 0

		held, _ = b.window.count()
		if full := held >= maxWindow; full != wasFull {
			wasFull = full
			if full {
				b.log.Warn("too many unconfirmed updates: new messages wait at Telegram", "count", held)
			}
		}
		if held > 0 {
			// Telegram answers at once while updates are unconfirmed.
			pause := time.NewTimer(b.timing.pollPause)
			select {
			case <-pause.C:
			case <-b.window.progress:
			case <-ctx.Done():
			}
			pause.Stop()
		}
	}
	return nil
}

// drain waits for the accepted work up to the drain time. It confirms along the way:
// if the process is killed meanwhile, fewer answers repeat.
func (b *Bot) drain() {
	ctx, cancel := context.WithTimeout(context.Background(), b.cfg.DrainTimeout)
	defer cancel()
	for {
		if _, unfinished := b.window.count(); unfinished == 0 {
			return
		}
		select {
		case <-b.window.progress:
			b.confirm(ctx)
		case <-ctx.Done():
			return
		}
	}
}

// confirm tells Telegram which updates are finished. The updates in the answer are
// ignored: it is used only at shutdown, and they stay for the next start.
func (b *Bot) confirm(ctx context.Context) {
	offset := b.window.offset()
	if offset == b.confirmed {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, b.timing.confirmLimit)
	defer cancel()
	if _, err := b.tg.getUpdates(ctx, offset, 0, 1); err != nil {
		b.log.Warn("finished updates not confirmed, they may repeat after a restart", "err", err)
		return
	}
	b.confirmed = offset
}

// spawn runs fn for a task. A panic ends the task, not the process.
func (b *Bot) spawn(t *task, fn func()) {
	b.tasks.Go(func() {
		defer func() {
			// The value and the stack stay out of the log: they may hold private data.
			if recover() != nil {
				b.log.Error("panic", "n", t.n)
				b.window.finish(t.update)
			}
		}()
		fn()
	})
}

// take applies the access rules to a new message and starts or queues its answer.
// It does not wait for anything.
func (b *Bot) take(work context.Context, m *message, s *seen, unlimited bool) {
	if m == nil || m.Chat.Type != "private" {
		b.window.finish(s)
		return
	}
	b.lastTask++
	t := &task{n: b.lastTask, update: s, m: m, key: b.answered.messageKey(m), received: time.Now(), notice: make(chan int64, 1)}
	if !b.allowed[m.Chat.ID] {
		now := b.now()
		if !b.refusals.begin(m.Chat.ID, now) {
			b.window.finish(s)
			return
		}
		b.spawn(t, func() { b.refuse(work, t, now) })
		return
	}

	t.rec, t.kind = m.recording()
	var r result
	switch {
	case t.rec == nil:
		r = result{reply: textHelp, outcome: "not_audio"}
	case t.rec.Size > b.cfg.MaxFile:
		r = result{reply: tooBigText(b.cfg.MaxFile), outcome: "too_big"}
	case b.tooLong(t.rec):
		r = result{reply: tooLongText(b.cfg.MaxAudio), outcome: "too_long"}
	default:
		t.lane = laneOf(t.rec)
		switch b.queue.add(t, unlimited) {
		case started:
			t.notice <- 0
			return
		case queued:
			b.spawn(t, func() { b.sendNotice(work, t) })
			return
		case chatFull:
			r = result{reply: textChatFull, outcome: "chat_queue_full"}
		case queueFull:
			r = result{reply: textBusy, outcome: "queue_full"}
		}
	}
	b.spawn(t, func() { b.answer(work, t, r) })
}

// refuse tells a stranger the number of the chat.
func (b *Bot) refuse(ctx context.Context, t *task, now time.Time) {
	err := b.send(ctx, b.timing.replyLimit, t.m.Chat.ID, 0, fmt.Sprintf(textRefusal, t.m.Chat.ID))
	sent := err == nil
	b.recordAnswer(t, err)
	b.refusals.end(t.m.Chat.ID, now, sent) // before finish: the next message may come right after
	b.log.Info("chat refused", "reply_sent", sent)
	if !b.leave(err) {
		b.window.finish(t.update)
	}
}

// sendNotice says that the recording waits. Best effort, like the status message
// that takes its place later.
func (b *Bot) sendNotice(ctx context.Context, t *task) {
	var id int64
	defer func() { t.notice <- id }()
	ctx, cancel := b.graceful(ctx)
	defer cancel()
	id, err := b.tg.sendMessage(ctx, t.m.Chat.ID, textQueued, t.m.ID, true)
	if err != nil {
		b.log.Warn("queue message not sent", "n", t.n, "err", err)
	}
}

// dropNotice removes the queue message of a recording left for the next start.
func (b *Bot) dropNotice(ctx context.Context, t *task) {
	ctx, cancel := b.graceful(ctx)
	defer cancel()
	b.deleteTemporary(ctx, t, <-t.notice, func() {})
}

// deleteTemporary calls tried after the first attempt, then goes on if it has to.
func (b *Bot) deleteTemporary(ctx context.Context, t *task, id int64, tried func()) {
	if id == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, b.timing.tgOutage)
	defer cancel()
	err := b.retry(ctx, func() error {
		err := b.tg.deleteMessage(ctx, t.m.Chat.ID, id)
		tried()
		return err
	})
	if err != nil {
		b.log.Warn("temporary message not deleted", "n", t.n, "err", err)
	}
}

// result is what came out of one recording. Everything except reply and text may be
// logged.
type result struct {
	reply      string // a message to the user, when there is no text
	text       string // of the recording, sent as a file
	note       string // says that the text was not corrected
	outcome    string
	correction string
	chars      int
	bytes      int64
	resent     bool
	left       bool // cut off by the shutdown: no reply, the next start does it again
	gaveUp     bool // Telegram did not give the recording in time
	err        error
}

// handle turns one recording from the queue into its answer.
func (b *Bot) handle(ctx context.Context, t *task) {
	defer b.queue.finish(t)
	b.log.Info("recording started", "n", t.n, "kind", t.kind, "lane", t.lane, "audio_s", t.rec.Duration,
		"file_bytes", t.rec.Size, "waited_ms", time.Since(t.received).Milliseconds(), "still_waiting", b.queue.waitingCount())
	b.answer(ctx, t, b.transcribe(ctx, t))
}

// leave reports whether a failed Telegram call should leave its update to the next
// start: the bot is stopping and the failure is not a final answer of Telegram.
func (b *Bot) leave(err error) bool {
	return err != nil && b.stopping.Load() && !isPermanent(err)
}

// recordAnswer puts a message on the list of answered ones, so it is not answered again
// after a restart. A reply that Telegram did not take for lack of an answer is left out:
// if the update comes again, that is one more chance for the text.
func (b *Bot) recordAnswer(t *task, sendErr error) {
	if sendErr == nil || isPermanent(sendErr) {
		b.answered.add(t.key, b.now())
	}
}

// answer sends the reply and finishes the update. When the shutdown cut the work off,
// it does not finish it: the next start gets the message again.
func (b *Bot) answer(ctx context.Context, t *task, r result) {
	var sendErr error
	if !r.left {
		limit := b.timing.replyLimit
		if r.gaveUp { // Telegram has had its time: only a short try to say so
			limit = b.timing.grace
		}
		if r.text != "" {
			sendErr = b.sendText(ctx, limit, t.m, r)
		} else {
			sendErr = b.send(ctx, limit, t.m.Chat.ID, t.m.ID, r.reply)
		}
		b.recordAnswer(t, sendErr)
		r.left = b.leave(sendErr)
	}
	attrs := []any{"n", t.n, "outcome", r.outcome, "reply_sent", !r.left && sendErr == nil, "file", r.text != "",
		"ms", time.Since(t.received).Milliseconds()}
	if t.rec != nil {
		attrs = append(attrs, "kind", t.kind, "audio_s", t.rec.Duration, "bytes", r.bytes,
			"chars", r.chars, "correction", r.correction, "resent", r.resent)
	}
	// Errors here are callError or fixed texts, so they are safe to log.
	if r.err != nil {
		attrs = append(attrs, "err", r.err)
	}
	if sendErr != nil {
		attrs = append(attrs, "send_err", sendErr)
	}
	if r.left {
		b.log.Info("message left for the next start", attrs...)
		return
	}
	if sendErr != nil && !isPermanent(sendErr) {
		b.log.Error("reply lost: Telegram did not take it in time", "n", t.n, "err", sendErr)
	}
	b.log.Info("message handled", attrs...)
	b.window.finish(t.update)
}

func (b *Bot) tooLong(rec *media) bool {
	return b.cfg.MaxAudio > 0 && rec.Duration > int64(b.cfg.MaxAudio/time.Second)
}

// transcribe turns a recording into the text of the reply. The status message is
// gone by the time it returns, whatever happened.
func (b *Bot) transcribe(ctx context.Context, t *task) (r result) {
	hideStatus := b.showStatus(ctx, t)
	defer hideStatus()
	defer func() {
		// The value and the stack stay out of the log: they may hold private data.
		if recover() != nil {
			r = result{reply: textFailed, outcome: "panic"}
		}
	}()

	job, sent, err := b.recognise(ctx, t)
	r.bytes, r.resent = sent.bytes, sent.again
	if err != nil {
		r = b.failure(ctx, err, r)
		if ce := asCallError(err); ce != nil && ce.retryable() && !r.left {
			r.left = b.leave(err)
			if r.gaveUp = ce.fromTelegram(); r.gaveUp && !r.left {
				b.log.Error("recording lost: Telegram did not give it in time", "n", t.n, "err", err)
			}
		}
		return r
	}

	r.correction = knownCorrection(job.Correction.Status)
	switch {
	case strings.TrimSpace(job.Text) == "":
		r.reply, r.outcome = textNoSpeech, "no_speech"
	case r.correction == "done" && strings.TrimSpace(job.CorrectedText) != "":
		r.text, r.outcome = strings.TrimSpace(job.CorrectedText), "corrected"
	case r.correction == "partial" && strings.TrimSpace(job.CorrectedText) != "":
		r.text, r.note, r.outcome = strings.TrimSpace(job.CorrectedText), textPartly, "partly_corrected"
	default:
		r.text, r.note, r.outcome = strings.TrimSpace(job.Text), textUncorrected, "uncorrected"
	}
	r.chars = utf8.RuneCountInString(r.text)
	return r
}

// failure picks the reply for an error.
func (b *Bot) failure(ctx context.Context, err error, r result) result {
	r.err = err
	ce := asCallError(err)
	var failed *jobFailure
	switch {
	case ctx.Err() != nil:
		r.left, r.outcome = true, "shutdown"
	case ce != nil && ce.tooBig:
		limit := b.cfg.MaxFile
		if ce.limit > 0 {
			limit = min(limit, ce.limit)
		}
		r.reply, r.outcome = tooBigText(limit), "too_big"
	case errors.As(err, &failed) && failed.reason == "too_long":
		limit := failed.limit
		if limit <= 0 {
			limit = b.cfg.MaxAudio
		}
		r.reply, r.outcome = tooLongText(limit), "too_long"
	case errors.As(err, &failed) && failed.reason == "unreadable_audio":
		r.reply, r.outcome = textNoSound, "unreadable"
	case errors.Is(err, errBusy):
		r.reply, r.outcome = textBusy, "busy"
	case errors.Is(err, context.DeadlineExceeded):
		r.reply, r.outcome = textTimeout, "timeout"
	case ce != nil && !ce.fromTelegram() && ce.code == http.StatusUnauthorized:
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
	case "done", "partial", "failed", "unavailable", "skipped":
		return status
	case "":
		return "none"
	default:
		return "unknown"
	}
}

// sending is what it took to give go-stt a recording.
type sending struct {
	bytes int64 // 0 when go-stt already had it
	again bool  // go-stt lost the job and got the recording a second time
}

// recognise runs one job to its end. A job go-stt has lost is sent again once.
func (b *Bot) recognise(ctx context.Context, t *task) (job sttJob, sent sending, err error) {
	ctx, cancel := context.WithTimeout(ctx, b.cfg.JobTimeout)
	defer cancel()
	req := newJobRequest(b.cfg.Token, t.m, t.rec, b.cfg.Language)
	for {
		var id string
		if id, err = b.place(ctx, t, req, &sent); err == nil {
			job, err = b.wait(ctx, t, id)
		}
		if errors.Is(err, errJobGone) && !sent.again {
			sent.again = true
			continue
		}
		if err != nil && ctx.Err() != nil {
			err = ctx.Err()
		}
		return job, sent, err
	}
}

// longAttempt is the most one attempt counts towards an outage: a longer one was busy
// moving a large file.
const longAttempt = 30 * time.Second

// place gets the recording into a job and returns its id. It waits out a restart of
// go-stt and a short failure of Telegram; go-stt knows the key, so no attempt can make a
// second job.
func (b *Bot) place(ctx context.Context, t *task, req jobRequest, sent *sending) (string, error) {
	var lost time.Duration
	pause := b.timing.jobPoll
	for {
		began := time.Now()
		id, err := b.tryPlace(ctx, t, req, sent)
		ce := asCallError(err)
		if ce == nil || !ce.retryable() || ctx.Err() != nil {
			return id, err
		}
		limit, longest := b.timing.sttOutage, b.timing.pauseMax
		if ce.fromTelegram() {
			limit, longest = b.timing.tgOutage, b.timing.floodPause
		}
		wait := max(pause, min(ce.retryAfter, longest))
		if lost += min(time.Since(began), longAttempt) + wait; lost >= limit {
			return "", err
		}
		if !sleep(ctx, wait) {
			return "", ctx.Err()
		}
		pause = min(pause*2, b.timing.pauseMax)
	}
}

func (b *Bot) tryPlace(ctx context.Context, t *task, req jobRequest, sent *sending) (string, error) {
	job, err := b.stt.find(ctx, req.key)
	if !errors.Is(err, errJobGone) {
		return job.ID, err
	}
	audio, err := b.tg.open(ctx, t.rec.FileID, b.cfg.MaxFile)
	if err != nil {
		return "", err
	}
	sent.bytes = audio.size
	id, err := b.stt.create(ctx, req, audio)
	// Another attempt reads the copy of the local server again, and so does the next start.
	if ctx.Err() == nil && !isRetryable(err) && !audio.remove() {
		b.log.Warn("recording not removed from the disk of the Bot API server", "n", t.n)
	}
	return id, err
}

// wait asks for the job until it ends and passes on its progress.
func (b *Bot) wait(ctx context.Context, t *task, id string) (sttJob, error) {
	began := time.Now()
	lastAnswer := began
	pause := b.timing.jobPoll
	for sleep(ctx, pause) {
		if time.Since(began) > time.Minute { // a long recording: seconds do not matter
			pause = 5 * b.timing.jobPoll
		}
		job, err := b.stt.job(ctx, id)
		if err != nil {
			if isRetryable(err) && time.Since(lastAnswer) < b.timing.sttOutage {
				continue
			}
			return sttJob{}, err
		}
		lastAnswer = time.Now()
		if job.Progress != nil {
			t.progress.Store(job.Progress)
			if job.Progress.TotalS > shortSeconds && b.queue.relane(t) {
				b.log.Info("recording is long after all", "n", t.n, "total_s", int(job.Progress.TotalS))
			}
		}
		switch job.Status {
		case "done":
			return job, nil
		case "failed":
			return sttJob{}, job.failure()
		}
	}
	return sttJob{}, ctx.Err()
}

// showStatus puts up the temporary message, in place of the queue message if there is
// one, keeps "typing" on and shows the progress of a long recording. The returned function takes both down. It waits for one
// attempt only: if Telegram fails, the attempts go on without holding back the reply.
func (b *Bot) showStatus(ctx context.Context, t *task) (hide func()) {
	typing, stopTyping := context.WithCancel(ctx)
	gone := make(chan struct{})
	b.spawn(t, func() {
		tried := sync.OnceFunc(func() { close(gone) })
		defer tried()
		// Not cancelled halfway: a message sent but not reported could not be deleted.
		sendCtx, cancel := b.graceful(ctx)
		defer cancel()
		id := <-t.notice
		var err error
		if id != 0 {
			err = b.tg.editMessage(sendCtx, t.m.Chat.ID, id, textStatus)
		} else {
			id, err = b.tg.sendMessage(sendCtx, t.m.Chat.ID, textStatus, t.m.ID, true)
		}
		if err != nil {
			b.log.Warn("status message not sent", "n", t.n, "err", err)
		}
		shown, next := textStatus, time.Now().Add(b.timing.progressEvery)
		for typing.Err() == nil {
			_ = b.tg.sendTyping(typing, t.m.Chat.ID)
			if text := progressText(t.progress.Load()); id != 0 && text != shown && time.Now().After(next) {
				pause := b.timing.progressEvery
				if err := b.tg.editMessage(typing, t.m.Chat.ID, id, text); err == nil {
					shown = text
				} else if ce := asCallError(err); ce != nil && typing.Err() == nil {
					// Never repeated: the next state is soon there.
					b.log.Warn("status message not updated", "n", t.n, "err", err)
					pause = max(pause, ce.retryAfter)
				}
				next = time.Now().Add(pause)
			}
			sleep(typing, b.timing.typingEvery)
		}
		b.deleteTemporary(sendCtx, t, id, tried)
	})
	return func() {
		stopTyping()
		<-gone
	}
}

// send sends a message of the bot itself. It takes at most limit.
func (b *Bot) send(ctx context.Context, limit time.Duration, chat, replyTo int64, text string) error {
	return b.deliver(ctx, limit, func(ctx context.Context) error {
		_, err := b.tg.sendMessage(ctx, chat, text, replyTo, false)
		return err
	})
}

// sendText sends the text of a recording as a file. The note is in the file too: the
// caption is lost when somebody passes the file on.
func (b *Bot) sendText(ctx context.Context, limit time.Duration, m *message, r result) error {
	text := r.text
	if r.note != "" {
		text += "\n\n" + r.note
	}
	return b.deliver(ctx, limit, func(ctx context.Context) error {
		return b.tg.sendText(ctx, m.Chat.ID, m.ID, text, r.note)
	})
}

// deliver repeats a message until Telegram has it, for at most limit.
func (b *Bot) deliver(ctx context.Context, limit time.Duration, send func(context.Context) error) error {
	ctx, cancel := b.graceful(ctx)
	defer cancel()
	ctx, cancelLimit := context.WithTimeout(ctx, limit)
	defer cancelLimit()
	return b.retry(ctx, func() error { return send(ctx) })
}

// retry repeats fn until it works, fails for good or ctx ends. A message that may have
// arrived is sent at most len(unsurePauses)+1 times, whatever fails in between. It returns
// the last error of fn, but not that of an attempt cut off by ctx: the one before says more.
func (b *Bot) retry(ctx context.Context, fn func() error) error {
	pause, unsurePauses := b.timing.retryBase, b.timing.unsurePauses
	var last error
	for {
		err := fn()
		if err != nil && ctx.Err() != nil && last != nil && !isPermanent(err) {
			return last
		}
		if !isRetryable(err) {
			return err
		}
		last = err
		ce := asCallError(err)
		wait := max(pause, min(ce.retryAfter, b.timing.floodPause))
		if ce.unsure {
			if len(unsurePauses) == 0 {
				return err
			}
			wait, unsurePauses = unsurePauses[0], unsurePauses[1:]
		} else {
			pause = min(pause*2, b.timing.pauseMax)
		}
		if !sleep(ctx, wait) {
			return err
		}
	}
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
