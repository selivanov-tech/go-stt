package tgbot

import (
	"sync"
	"time"
)

const (
	refusalEvery = time.Hour
	maxRefusals  = 1000 // chats remembered at once, so strangers cannot grow the map
)

// refusals remembers who was refused recently.
type refusals struct {
	mu      sync.Mutex
	last    map[int64]time.Time
	sending map[int64]bool // at most maxWindow entries
}

func newRefusals() *refusals {
	return &refusals{last: make(map[int64]time.Time), sending: make(map[int64]bool)}
}

// begin reports whether this chat may get a refusal now. After true, call end.
func (r *refusals) begin(chat int64, now time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if t, ok := r.last[chat]; r.sending[chat] || ok && now.Sub(t) < refusalEvery {
		return false
	}
	if len(r.last) >= maxRefusals {
		for id, t := range r.last {
			if now.Sub(t) >= refusalEvery {
				delete(r.last, id)
			}
		}
		if len(r.last) >= maxRefusals {
			return false
		}
	}
	r.sending[chat] = true
	return true
}

// end records the refusal only if it was sent: otherwise the next message gets one.
func (r *refusals) end(chat int64, now time.Time, sent bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.sending, chat)
	if sent {
		r.last[chat] = now
	}
}
