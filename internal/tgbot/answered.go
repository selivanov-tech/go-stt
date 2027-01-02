package tgbot

import (
	"cmp"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"syscall"
	"time"
)

const (
	answeredFile = "answered.json"
	// Telegram keeps an unconfirmed update for 24 hours.
	answeredFor = 48 * time.Hour
	// maxAnswered is far more than needed: everything answered after an update that is
	// still unconfirmed is unconfirmed too, and there are at most maxWindow of those.
	maxAnswered = 1000
	// maxAnsweredFile is a bound for reading; the largest list takes a tenth of it.
	maxAnsweredFile = 1 << 20
)

// answered is the list of messages that have their answer but may come again after a
// restart: an update is confirmed only when every earlier one is finished, and a long
// recording can hold that back for an hour. On the disk it has keyed hashes and times,
// nothing else. Without a directory there is no list, and such messages are answered again.
//
// The list never holds back a text: when it cannot be read or written, the bot logs that
// and goes on.
type answered struct {
	dir   string
	token Secret
	log   *slog.Logger

	mu      sync.Mutex
	at      map[string]int64 // key to Unix time
	failing bool             // the last write failed
}

func newAnswered(dir string, token Secret, log *slog.Logger) *answered {
	return &answered{dir: dir, token: token, log: log, at: make(map[string]int64)}
}

// key cannot be turned back into an id without the bot token.
func (a *answered) key(kind string, of ...any) string {
	mac := hmac.New(sha256.New, []byte(a.token.reveal()))
	_, _ = fmt.Fprintf(mac, "answered 1\n%s\n%v", kind, of)
	return hex.EncodeToString(mac.Sum(nil)[:16])
}

func (a *answered) messageKey(m *message) string { return a.key("message", m.Chat.ID, m.ID) }

func (a *answered) pressKey(q *callbackQuery) string { return a.key("press", q.ID) }

// keyOf returns "" for an update that gets no answer.
func (a *answered) keyOf(u update) string {
	switch {
	case u.Press != nil:
		return a.pressKey(u.Press)
	case u.Message != nil:
		return a.messageKey(u.Message)
	default:
		return ""
	}
}

func (a *answered) has(key string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	_, ok := a.at[key]
	return ok
}

// add stores the key before it returns. Call it right after the answer was sent and
// before the update is finished.
func (a *answered) add(key string, now time.Time) {
	if a.dir == "" {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.at[key] = now.Unix()
	a.trim(now)
	a.save()
}

// trim drops what is too old, and the oldest beyond maxAnswered. a.mu must be held.
func (a *answered) trim(now time.Time) {
	for key, at := range a.at {
		if age := now.Sub(time.Unix(at, 0)).Abs(); age >= answeredFor { // also after a jump of the clock
			delete(a.at, key)
		}
	}
	if len(a.at) <= maxAnswered {
		return
	}
	keys := make([]string, 0, len(a.at))
	for key := range a.at {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(x, y string) int { return cmp.Compare(a.at[x], a.at[y]) })
	for _, key := range keys[:len(keys)-maxAnswered] {
		delete(a.at, key)
	}
}

// load reads the list of the process before and checks at once that it can be written.
func (a *answered) load(now time.Time) {
	if a.dir == "" {
		a.log.Warn("TGBOT_STATE_DIR is not set: answers can repeat after a restart")
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.read(); err != nil {
		a.log.Warn("list of answered messages not read, starting a new one: answers can repeat", "reason", diskReason(err))
	}
	a.trim(now)
	a.save()
	a.log.Info("list of answered messages", "count", len(a.at))
}

type answeredList struct {
	Answered map[string]int64 `json:"answered"`
}

var errBrokenList = errors.New("broken file")

func (a *answered) read() error {
	f, err := os.Open(filepath.Join(a.dir, answeredFile))
	if errors.Is(err, fs.ErrNotExist) {
		return nil // the first start; a missing directory shows when the list is written
	}
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	data, err := io.ReadAll(io.LimitReader(f, maxAnsweredFile))
	if err != nil {
		return err
	}
	var list answeredList
	if json.Unmarshal(data, &list) != nil {
		return errBrokenList
	}
	for key, at := range list.Answered {
		a.at[key] = at
	}
	return nil
}

// save replaces the file as a whole, so a kill leaves the old list or the new one. It logs
// the first failure of a row and its end. a.mu must be held.
func (a *answered) save() {
	err := a.write()
	switch {
	case err != nil && !a.failing:
		a.log.Error("list of answered messages not written: answers can repeat after a restart", "reason", diskReason(err))
	case err == nil && a.failing:
		a.log.Info("list of answered messages is written again")
	}
	a.failing = err != nil
}

func (a *answered) write() error {
	data, err := json.Marshal(answeredList{a.at})
	if err != nil {
		return err
	}
	name := filepath.Join(a.dir, answeredFile)
	f, err := os.OpenFile(name+".tmp", os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	return os.Rename(name+".tmp", name)
}

// diskReason names an error of the file system without the path.
func diskReason(err error) string {
	var errno syscall.Errno
	switch {
	case errors.As(err, &errno):
		return errno.Error()
	case errors.Is(err, errBrokenList):
		return err.Error()
	default:
		return "unexpected error"
	}
}
