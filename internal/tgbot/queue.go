package tgbot

import (
	"sync"
	"sync/atomic"
	"time"
)

// maxWindow is the most updates one getUpdates can return. Telegram starts from the
// oldest unconfirmed one, so the bot never holds more than this many at once.
const maxWindow = 100

// seen is an update the bot has received and not yet confirmed to Telegram.
type seen struct {
	id       int64
	finished bool
}

// window holds the received updates in the order they came. Telegram confirms by
// offset, which covers every earlier update too, so the offset may only pass an
// unbroken run of finished ones.
type window struct {
	mu       sync.Mutex
	updates  []*seen
	next     int64         // offset once updates is empty
	progress chan struct{} // holds a token while the offset can move forward
}

func newWindow() *window { return &window{progress: make(chan struct{}, 1)} }

// add takes a received update. It returns nil for one that is already here: Telegram
// repeats all unconfirmed updates in every answer.
func (w *window) add(id int64) *seen {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, u := range w.updates {
		if u.id == id {
			return nil
		}
	}
	u := &seen{id: id}
	w.updates = append(w.updates, u)
	return u
}

// finish marks an update that needs no more work.
func (w *window) finish(u *seen) {
	w.mu.Lock()
	defer w.mu.Unlock()
	u.finished = true
	if len(w.updates) > 0 && w.updates[0].finished {
		select {
		case w.progress <- struct{}{}:
		default:
		}
	}
}

// offset forgets the finished updates at the front and returns the offset that
// confirms them. Call it only to send that offset at once: an update forgotten here
// would look new if Telegram returned it again.
func (w *window) offset() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	for len(w.updates) > 0 && w.updates[0].finished {
		w.next = w.updates[0].id + 1
		w.updates = w.updates[1:]
	}
	select {
	case <-w.progress:
	default:
	}
	if len(w.updates) > 0 {
		return w.updates[0].id
	}
	return w.next
}

// count returns how many updates are held and how many of them are unfinished.
func (w *window) count() (held, unfinished int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, u := range w.updates {
		if !u.finished {
			unfinished++
		}
	}
	return len(w.updates), unfinished
}

// task is one message that gets an answer.
type task struct {
	n        int // number within this process, to match log lines
	update   *seen
	m        *message
	rec      *media // nil when the message has no recording
	kind     string
	received time.Time
	progress atomic.Pointer[progress] // nil for a short recording
	notice   chan int64               // gives the id of the "in the queue" message once, 0 if there is none
}

type admission int

const (
	started admission = iota
	queued
	chatFull
	queueFull
)

// queue runs recordings: at most one per chat at a time, at most workers in all, the
// oldest first. It holds file ids and numbers only; audio is fetched by run.
type queue struct {
	workers int
	perChat int // recordings of one chat beside the running one
	total   int // recordings of all chats beside the running ones
	run     func(*task)

	mu       sync.Mutex
	waiting  []*task
	busy     map[int64]bool // chats with a running recording
	accepted map[int64]int  // per chat, running and waiting
	closed   bool
}

func newQueue(workers, perChat, total int, run func(*task)) *queue {
	return &queue{workers: workers, perChat: perChat, total: total, run: run,
		busy: make(map[int64]bool), accepted: make(map[int64]int)}
}

// add accepts a recording or says which limit it is over. run must not block.
func (q *queue) add(t *task, unlimited bool) admission {
	chat := t.m.Chat.ID
	q.mu.Lock()
	defer q.mu.Unlock()
	switch {
	case unlimited:
	case q.accepted[chat] > q.perChat:
		return chatFull
	case len(q.waiting)+len(q.busy) >= q.workers+q.total:
		return queueFull
	}
	q.accepted[chat]++
	q.waiting = append(q.waiting, t)
	q.startNext()
	// Only this task can have started: the others were already blocked.
	if n := len(q.waiting); n > 0 && q.waiting[n-1] == t {
		return queued
	}
	return started
}

// finish frees the chat and the worker of a recording.
func (q *queue) finish(t *task) {
	chat := t.m.Chat.ID
	q.mu.Lock()
	defer q.mu.Unlock()
	delete(q.busy, chat)
	if q.accepted[chat]--; q.accepted[chat] <= 0 {
		delete(q.accepted, chat)
	}
	q.startNext()
}

func (q *queue) startNext() {
	for i := 0; i < len(q.waiting) && len(q.busy) < q.workers && !q.closed; {
		t := q.waiting[i]
		if q.busy[t.m.Chat.ID] {
			i++
			continue
		}
		q.waiting = append(q.waiting[:i:i], q.waiting[i+1:]...)
		q.busy[t.m.Chat.ID] = true
		q.run(t)
	}
}

func (q *queue) waitingCount() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.waiting)
}

// close starts nothing more and returns the recordings that never started.
func (q *queue) close() []*task {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.closed = true
	left := q.waiting
	q.waiting = nil
	return left
}
