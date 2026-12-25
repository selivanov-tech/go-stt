package tgbot

import "time"

const (
	refusalEvery = time.Hour
	maxRefusals  = 1000 // chats remembered at once, so strangers cannot grow the map
)

// refusals remembers who was refused recently. Only the polling loop uses it.
type refusals struct {
	last map[int64]time.Time
}

func newRefusals() *refusals { return &refusals{last: make(map[int64]time.Time)} }

// due reports whether this chat may get a refusal now, and records it if so.
func (r *refusals) due(chat int64, now time.Time) bool {
	if t, ok := r.last[chat]; ok && now.Sub(t) < refusalEvery {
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
	r.last[chat] = now
	return true
}
