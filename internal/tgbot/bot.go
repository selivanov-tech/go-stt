package tgbot

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// timing holds every wait of the bot; tests shrink them.
type timing struct {
	longPoll     time.Duration // how long Telegram holds an empty getUpdates
	backoffMin   time.Duration // after a failed getUpdates, doubled up to backoffMax
	backoffMax   time.Duration
	retryBase    time.Duration   // between attempts of one Telegram call, doubled up to pauseMax
	pauseMax     time.Duration   // the same for submitting a job, which starts at jobPoll
	floodPause   time.Duration   // the most to wait before asking again, whatever a 429 says
	tgOutage     time.Duration   // how long one download or one reply may take, failures included
	unsurePauses []time.Duration // after a message that may have arrived; no more attempts than these and one
	typingEvery  time.Duration   // Telegram shows "typing" for 5 s
	pollPause    time.Duration   // between getUpdates calls while some work is unfinished
	jobPoll      time.Duration   // between job status requests
	sttOutage    time.Duration   // how long go-stt may be stopping, down or starting
	confirmLimit time.Duration   // for one confirmation at shutdown
	grace        time.Duration   // for clean-up messages after the drain time or a failed download
}

// pollPause must stay above 0.5 s: for the same offset repeated sooner Telegram
// returns one update only. confirmLimit must stay above 3 s: Telegram may hold a
// repeated offset that long. unsurePauses with their attempts must fit into tgOutage and
// reach far into it: short ones would be over before a short outage is. At shutdown the
// bot needs at most Config.DrainTimeout + 2×grace (status message, then reply) +
// confirmLimit.
var defaultTiming = timing{
	longPoll:     50 * time.Second,
	backoffMin:   time.Second,
	backoffMax:   30 * time.Second,
	retryBase:    time.Second,
	pauseMax:     10 * time.Second,
	floodPause:   time.Minute,
	tgOutage:     5 * time.Minute,
	unsurePauses: []time.Duration{5 * time.Second, 40 * time.Second, 3 * time.Minute},
	typingEvery:  4 * time.Second,
	pollPause:    time.Second,
	jobPoll:      time.Second,
	sttOutage:    5 * time.Minute,
	confirmLimit: 5 * time.Second,
	grace:        2 * time.Second,
}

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
	b.log.Info("bot started", "allowed_chats", len(b.allowed), "workers", b.cfg.Workers)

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
		fresh := 0
		for _, u := range updates {
			if s := b.window.add(u.ID); s != nil {
				fresh++
				b.take(work, u.Message, s, catchingUp)
			}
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
	t := &task{n: b.lastTask, update: s, m: m, received: time.Now(), notice: make(chan int64, 1)}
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
	_, err := b.send(ctx, b.timing.tgOutage, t.m.Chat.ID, 0, fmt.Sprintf(textRefusal, t.m.Chat.ID))
	sent := err == nil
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

// result is what came out of one recording. Everything except reply may be logged.
type result struct {
	reply      string
	outcome    string
	correction string
	chars      int
	bytes      int
	resent     bool
	left       bool // cut off by the shutdown: no reply, the next start does it again
	gaveUp     bool // Telegram did not give the recording in time
	err        error
}

// handle turns one recording from the queue into its answer.
func (b *Bot) handle(ctx context.Context, t *task) {
	defer b.queue.finish(t)
	b.log.Info("recording started", "n", t.n, "kind", t.kind, "audio_s", t.rec.Duration,
		"file_bytes", t.rec.Size, "waited_ms", time.Since(t.received).Milliseconds(), "still_waiting", b.queue.waitingCount())
	b.answer(ctx, t, b.transcribe(ctx, t))
}

// leave reports whether a failed Telegram call should leave its update to the next
// start: the bot is stopping and the failure is not a final answer of Telegram.
func (b *Bot) leave(err error) bool {
	return err != nil && b.stopping.Load() && !isPermanent(err)
}

// answer sends the reply and finishes the update. When the shutdown cut the work off,
// it does not finish it: the next start gets the message again.
func (b *Bot) answer(ctx context.Context, t *task, r result) {
	var parts int
	var sendErr error
	if !r.left {
		limit := b.timing.tgOutage
		if r.gaveUp { // Telegram has had its time: only a short try to say so
			limit = b.timing.grace
		}
		parts, sendErr = b.send(ctx, limit, t.m.Chat.ID, t.m.ID, r.reply)
		r.left = b.leave(sendErr)
	}
	attrs := []any{"n", t.n, "outcome", r.outcome, "reply_sent", !r.left && sendErr == nil, "parts", parts,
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

	audio, err := b.fetch(ctx, t.rec)
	if err != nil {
		r = b.failure(ctx, err, result{})
		if r.outcome == "failed" && isRetryable(err) {
			r.gaveUp, r.left = true, b.leave(err)
			if !r.left {
				b.log.Error("recording lost: Telegram did not give it in time", "n", t.n, "err", err)
			}
		}
		return r
	}
	r.bytes = len(audio)
	job, resent, err := b.recognise(ctx, jobRequest(audio, b.cfg.Language))
	r.resent = resent
	if err != nil {
		return b.failure(ctx, err, r)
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
func (b *Bot) failure(ctx context.Context, err error, r result) result {
	r.err = err
	ce := asCallError(err)
	switch {
	case ctx.Err() != nil:
		r.left, r.outcome = true, "shutdown"
	case ce != nil && ce.tooBig:
		r.reply, r.outcome = tooBigText(b.cfg.MaxFile), "too_big"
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
	ctx, cancel := context.WithTimeout(ctx, b.timing.tgOutage)
	defer cancel()
	var audio []byte
	err := b.retry(ctx, func() error {
		s, err := b.tg.open(ctx, rec.FileID, b.cfg.MaxFile)
		if err != nil {
			return err
		}
		defer func() { _ = s.Close() }()
		audio, err = io.ReadAll(s)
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

// submit waits out a go-stt restart: a refused or broken connection, or the 503 it
// answers while it stops. After any other error the job may already be in the queue.
func (b *Bot) submit(ctx context.Context, body []byte) (string, error) {
	var down time.Time // since when
	pause := b.timing.jobPoll
	for {
		id, err := b.stt.submit(ctx, body)
		ce := asCallError(err)
		if ce == nil || (ce.kind != kindConnection && ce.code != http.StatusServiceUnavailable) {
			return id, err
		}
		if down.IsZero() {
			down = time.Now()
		}
		if time.Since(down) >= b.timing.sttOutage {
			return "", err
		}
		wait := pause
		if ce.retryAfter > 0 {
			wait = min(max(ce.retryAfter, b.timing.jobPoll), b.timing.pauseMax)
		}
		if !sleep(ctx, wait) {
			return "", ctx.Err()
		}
		pause = min(pause*2, b.timing.pauseMax)
	}
}

// showStatus puts up the temporary message, in place of the queue message if there is
// one, and keeps "typing" on. The returned function takes both down. It waits for one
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
		for typing.Err() == nil {
			_ = b.tg.sendTyping(typing, t.m.Chat.ID)
			sleep(typing, b.timing.typingEvery)
		}
		b.deleteTemporary(sendCtx, t, id, tried)
	})
	return func() {
		stopTyping()
		<-gone
	}
}

// send sends text in as many messages as it needs; the first answers replyTo. All of
// it takes at most limit. A part that failed is tried again, the ones before it are not.
func (b *Bot) send(ctx context.Context, limit time.Duration, chat, replyTo int64, text string) (parts int, err error) {
	ctx, cancel := b.graceful(ctx)
	defer cancel()
	ctx, cancelLimit := context.WithTimeout(ctx, limit)
	defer cancelLimit()
	for _, part := range splitMessage(text, maxMessage) {
		err = b.retry(ctx, func() error {
			_, err := b.tg.sendMessage(ctx, chat, part, replyTo, false)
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
