package tgbot

import (
	"context"
	"io"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

// callbackQuery is a press of the button under a file the bot has sent.
type callbackQuery struct {
	ID   string `json:"id"`
	From struct {
		ID int64 `json:"id"`
	} `json:"from"`
	Message *message `json:"message"`
	Data    string   `json:"data"`
}

// maxTextFile is more than one message can be: 4096 units of up to 3 bytes and the mark.
const maxTextFile = 16 << 10

// pressEvery is how long further presses of the same button send nothing: they were made
// before the button went away.
const pressEvery = time.Minute

type buttonID struct{ chat, message int64 }

// presses remembers the buttons in work and those just done.
type presses struct {
	mu   sync.Mutex
	done map[buttonID]time.Time // zero while in work
}

func newPresses() *presses { return &presses{done: make(map[buttonID]time.Time)} }

// begin reports whether this press should send the text. After true, call end.
func (p *presses) begin(id buttonID, now time.Time) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	for id, at := range p.done {
		if !at.IsZero() && now.Sub(at) >= pressEvery {
			delete(p.done, id)
		}
	}
	if _, ok := p.done[id]; ok {
		return false
	}
	p.done[id] = time.Time{}
	return true
}

func (p *presses) end(id buttonID, now time.Time, sent bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if sent {
		p.done[id] = now
	} else {
		delete(p.done, id)
	}
}

// takePress starts the answer to a button. Like take, it does not wait for anything.
func (b *Bot) takePress(work context.Context, q *callbackQuery, s *seen) {
	b.lastTask++
	t := &task{n: b.lastTask, update: s, m: q.Message, key: b.answered.pressKey(q), received: time.Now()}
	m := q.Message
	// In a private chat the chat and the person have the same id.
	if m == nil || m.Chat.Type != "private" || !b.allowed[m.Chat.ID] || q.From.ID != m.Chat.ID {
		b.spawn(t, func() {
			b.answerPress(work, t, q, "")
			b.log.Info("button refused", "n", t.n)
			b.window.finish(s)
		})
		return
	}
	id := buttonID{m.Chat.ID, m.ID}
	fresh := q.Data == buttonData && b.presses.begin(id, b.now())
	b.spawn(t, func() {
		if !fresh {
			b.answerPress(work, t, q, "")
			b.window.finish(s)
			return
		}
		sent := false
		defer func() { b.presses.end(id, b.now(), sent) }()
		sent = b.sendAsMessage(work, t, q)
	})
}

// answerPress takes the waiting sign off the button. One try: Telegram soon forgets the
// press, and the text is what matters.
func (b *Bot) answerPress(ctx context.Context, t *task, q *callbackQuery, alert string) bool {
	ctx, cancel := b.graceful(ctx)
	defer cancel()
	err := b.tg.answerCallbackQuery(ctx, q.ID, alert)
	if err != nil {
		b.log.Warn("button not answered", "n", t.n, "err", err)
	}
	return err == nil
}

// sendAsMessage reads the file back from Telegram and sends its text as a message.
func (b *Bot) sendAsMessage(ctx context.Context, t *task, q *callbackQuery) (sent bool) {
	m := q.Message
	var text, outcome string
	var err error
	if m.Date == 0 || m.Document == nil {
		// Telegram does not show the bot this message any more.
		if b.answerPress(ctx, t, q, textOldFile) {
			b.recordAnswer(t, nil)
			b.log.Info("button handled", "n", t.n, "outcome", "too_old")
			b.window.finish(t.update)
			return true
		}
		text, outcome = textOldFile, "too_old"
	} else {
		b.answerPress(ctx, t, q, "")
		text, err = b.readBack(ctx, m.Document)
		outcome = "sent"
		if err != nil {
			if b.leave(err) || ctx.Err() != nil {
				b.log.Info("button left for the next start", "n", t.n, "err", err)
				return false
			}
			text, outcome = textUnreadFile, "not_read"
		}
	}
	sendErr := b.send(ctx, b.timing.replyLimit, m.Chat.ID, m.ID, text)
	b.recordAnswer(t, sendErr)
	attrs := []any{"n", t.n, "outcome", outcome, "reply_sent", sendErr == nil, "ms", time.Since(t.received).Milliseconds()}
	if err != nil {
		attrs = append(attrs, "err", err)
	}
	if sendErr != nil {
		attrs = append(attrs, "send_err", sendErr)
	}
	if b.leave(sendErr) {
		b.log.Info("button left for the next start", attrs...)
		return false
	}
	b.log.Info("button handled", attrs...)
	if sent = err == nil && sendErr == nil; sent {
		b.removeButton(ctx, t)
	}
	b.window.finish(t.update)
	return sent
}

// readBack returns the text of a file the bot has sent.
func (b *Bot) readBack(ctx context.Context, file *media) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, b.timing.tgOutage)
	defer cancel()
	var data []byte
	err := b.retry(ctx, func() error {
		s, err := b.tg.open(ctx, file.FileID, maxTextFile)
		if err != nil {
			return err
		}
		defer func() { _ = s.Close() }()
		if data, err = io.ReadAll(s); err != nil {
			return err
		}
		if !s.remove() {
			b.log.Warn("text not removed from the disk of the Bot API server")
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	text := strings.TrimSpace(strings.TrimPrefix(string(data), textMark))
	if text == "" || !utf8.ValidString(text) || !fitsOneMessage(text) {
		return "", &callError{op: "telegram file", kind: kindDecode}
	}
	return text, nil
}

// removeButton is best effort: a button left there works again.
func (b *Bot) removeButton(ctx context.Context, t *task) {
	ctx, cancel := b.graceful(ctx)
	defer cancel()
	if err := b.tg.removeButton(ctx, t.m.Chat.ID, t.m.ID); err != nil {
		b.log.Warn("button not removed", "n", t.n, "err", err)
	}
}
