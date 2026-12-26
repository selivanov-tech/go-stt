package tgbot

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	friend   = int64(700100200)
	stranger = int64(800300400)
	audioRaw = "OggS fake audio bytes"
)

// apiCall is one request the fake Telegram got.
type apiCall struct {
	method string
	params map[string]any
}

func (c apiCall) text() string { s, _ := c.params["text"].(string); return s }
func (c apiCall) chat() int64  { f, _ := c.params["chat_id"].(float64); return int64(f) }
func (c apiCall) replyTo() int64 {
	p, _ := c.params["reply_parameters"].(map[string]any)
	f, _ := p["message_id"].(float64)
	return int64(f)
}

// fakeTelegram serves the Bot API methods the bot uses.
type fakeTelegram struct {
	*httptest.Server
	mu      sync.Mutex
	updates []map[string]any
	calls   []apiCall
	nextID  int
	file    []byte
	// hook may answer a call instead of the fake; n counts calls of that method from 1.
	hook func(w http.ResponseWriter, r *http.Request, method string, n int) bool
}

func newFakeTelegram(t *testing.T) *fakeTelegram {
	f := &fakeTelegram{nextID: 5000, file: []byte(audioRaw)}
	f.Server = httptest.NewServer(f)
	t.Cleanup(f.Close)
	return f
}

func (f *fakeTelegram) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	method, isAPI := strings.CutPrefix(r.URL.Path, "/bot"+testToken+"/")
	if !isAPI {
		if !strings.HasPrefix(r.URL.Path, "/file/bot"+testToken+"/") {
			http.Error(w, `{"ok":false,"error_code":404}`, http.StatusNotFound)
			return
		}
		method = "download"
	}
	call := apiCall{method: method}
	_ = json.NewDecoder(r.Body).Decode(&call.params)

	f.mu.Lock()
	f.calls = append(f.calls, call)
	n := 0
	for _, c := range f.calls {
		if c.method == method {
			n++
		}
	}
	hook := f.hook
	f.mu.Unlock()
	if hook != nil && hook(w, r, method, n) {
		return
	}

	ok := func(result any) { _ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "result": result}) }
	switch method {
	case "getUpdates":
		offset, _ := call.params["offset"].(float64)
		pending := []map[string]any{}
		f.mu.Lock()
		for _, u := range f.updates {
			if u["update_id"].(int) >= int(offset) {
				pending = append(pending, u)
			}
		}
		f.mu.Unlock()
		if len(pending) == 0 {
			time.Sleep(5 * time.Millisecond) // stands in for the long poll
		}
		ok(pending)
	case "sendMessage":
		f.mu.Lock()
		f.nextID++
		id := f.nextID
		f.mu.Unlock()
		ok(map[string]any{"message_id": id})
	case "getFile":
		ok(map[string]any{"file_id": "f", "file_path": "voice/secret_path.oga", "file_size": len(f.file)})
	case "download":
		_, _ = w.Write(f.file)
	default:
		ok(true)
	}
}

func (f *fakeTelegram) setHook(h func(http.ResponseWriter, *http.Request, string, int) bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.hook = h
}

// push queues an update with a message from a private chat.
func (f *fakeTelegram) push(chat int64, content map[string]any) (messageID int64) {
	return f.pushFrom(chat, "private", content)
}

func (f *fakeTelegram) pushFrom(chat int64, chatType string, content map[string]any) int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := len(f.updates) + 1
	msg := map[string]any{
		"message_id": 100 + n,
		"chat":       map[string]any{"id": chat, "type": chatType, "first_name": "Secretname"},
		"from":       map[string]any{"id": chat, "username": "secret_username"},
	}
	for k, v := range content {
		msg[k] = v
	}
	f.updates = append(f.updates, map[string]any{"update_id": 9000 + n, "message": msg})
	return int64(100 + n)
}

// made returns the calls of the given methods, in order.
func (f *fakeTelegram) made(methods ...string) []apiCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []apiCall
	for _, c := range f.calls {
		for _, m := range methods {
			if c.method == m {
				out = append(out, c)
			}
		}
	}
	return out
}

// replies are the messages sent to the user without the temporary one.
func (f *fakeTelegram) replies() []apiCall {
	var out []apiCall
	for _, c := range f.made("sendMessage") {
		if c.text() != textStatus {
			out = append(out, c)
		}
	}
	return out
}

// fakeSTT follows the API contract of go-stt.
type fakeSTT struct {
	*httptest.Server
	mu       sync.Mutex
	requests []map[string]any
	polls    int
	auth     []string                                // "METHOD Authorization" of every request, in order
	submit   func(w http.ResponseWriter, n int) bool // may answer the n-th submit itself
	status   func(w http.ResponseWriter, id string, n int)
}

func newFakeSTT(t *testing.T) *fakeSTT {
	f := &fakeSTT{}
	f.status = answerJob(corrected("raw text", "Fixed text."))
	f.Server = httptest.NewServer(f)
	t.Cleanup(f.Close)
	return f
}

func (f *fakeSTT) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.auth = append(f.auth, r.Method+" "+strings.Join(r.Header.Values("Authorization"), ","))
	f.mu.Unlock()
	if r.Method == http.MethodPost && r.URL.Path == "/v1/jobs" {
		var req map[string]any
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
		f.mu.Lock()
		f.requests = append(f.requests, req)
		n := len(f.requests)
		f.mu.Unlock()
		if f.submit != nil && f.submit(w, n) {
			return
		}
		w.WriteHeader(http.StatusAccepted)
		_, _ = fmt.Fprintf(w, `{"job_id":"job-%d","status":"queued"}`, n)
		return
	}
	id, ok := strings.CutPrefix(r.URL.Path, "/v1/jobs/")
	if !ok {
		http.NotFound(w, r)
		return
	}
	f.mu.Lock()
	f.polls++
	n := f.polls
	f.mu.Unlock()
	f.status(w, id, n)
}

func (f *fakeSTT) submitted() []map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]map[string]any(nil), f.requests...)
}

// seen returns the method and Authorization header of every request.
func (f *fakeSTT) seen() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.auth...)
}

// unauthorized answers like go-stt, plus a token echo that must not reach the log.
func unauthorized(w http.ResponseWriter) {
	w.Header().Set("WWW-Authenticate", "Bearer")
	w.WriteHeader(http.StatusUnauthorized)
	_, _ = w.Write([]byte(`{"error":"bad token ` + testSTTToken + `"}`))
}

func corrected(text, fixed string) map[string]any {
	return map[string]any{"status": "done", "text": text, "corrected_text": fixed,
		"correction": map[string]any{"status": "done"}}
}

// answerJob reports queued, running and then the given job.
func answerJob(job map[string]any) func(http.ResponseWriter, string, int) {
	return func(w http.ResponseWriter, _ string, n int) {
		switch n {
		case 1:
			_, _ = w.Write([]byte(`{"status":"queued"}`))
		case 2:
			_, _ = w.Write([]byte(`{"status":"running"}`))
		default:
			_ = json.NewEncoder(w).Encode(job)
		}
	}
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// rig is a bot between the two fakes.
type rig struct {
	t    *testing.T
	tg   *fakeTelegram
	stt  *fakeSTT
	bot  *Bot
	log  *syncBuffer
	stop func() error // cancels Run and returns its error
	// patience is how long waitFor waits. The largest file through the real service
	// takes longer than the default on a slow machine with the race detector.
	patience time.Duration
}

func newRig(t *testing.T, change func(*Config)) *rig {
	t.Helper()
	r := &rig{t: t, tg: newFakeTelegram(t), stt: newFakeSTT(t), log: &syncBuffer{}, patience: 5 * time.Second}
	cfg := Config{
		Token:        NewSecret(testToken),
		AllowedChats: []int64{friend},
		STTURL:       r.stt.URL,
		Language:     "ru",
		Workers:      2,
		JobTimeout:   5 * time.Second,
	}
	if change != nil {
		change(&cfg)
	}
	r.bot = newBot(cfg, slog.New(slog.NewTextHandler(r.log, nil)), r.tg.URL)
	r.bot.timing = timing{
		longPoll:     time.Second,
		backoffMin:   time.Millisecond,
		backoffMax:   5 * time.Millisecond,
		retryBase:    time.Millisecond,
		typingEvery:  5 * time.Millisecond,
		jobPoll:      2 * time.Millisecond,
		sttOutage:    150 * time.Millisecond,
		confirmLimit: time.Second,
		drain:        50 * time.Millisecond,
		grace:        time.Second,
	}
	return r
}

func (r *rig) start() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.bot.Run(ctx) }()
	var once sync.Once
	var err error
	r.stop = func() error {
		once.Do(func() {
			cancel()
			select {
			case err = <-done:
			case <-time.After(10 * time.Second):
				r.t.Error("the bot did not stop")
			}
		})
		return err
	}
	r.t.Cleanup(func() { _ = r.stop() })
}

func (r *rig) waitFor(what string, cond func() bool) {
	r.t.Helper()
	for deadline := time.Now().Add(r.patience); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		if cond() {
			return
		}
	}
	r.t.Fatalf("timed out waiting for %s; log:\n%s", what, r.log)
}

// oneReply waits until the message is handled and returns the only reply.
func (r *rig) oneReply() apiCall {
	r.t.Helper()
	r.waitFor("a handled message", func() bool { return strings.Contains(r.log.String(), "message handled") })
	got := r.tg.replies()
	if len(got) != 1 {
		r.t.Fatalf("%d replies, want 1: %+v", len(got), got)
	}
	return got[0]
}

// statusGone checks that every temporary message was deleted.
func (r *rig) statusGone() {
	r.t.Helper()
	shown := 0
	for _, c := range r.tg.made("sendMessage") {
		if c.text() == textStatus {
			shown++
		}
	}
	if deleted := len(r.tg.made("deleteMessage")); shown == 0 || deleted != shown {
		r.t.Fatalf("status messages: %d shown, %d deleted", shown, deleted)
	}
}

func voice() map[string]any {
	return map[string]any{"voice": map[string]any{"file_id": "f", "mime_type": "audio/ogg", "duration": 12, "file_size": len(audioRaw)}}
}

func sentAudio(t *testing.T, req map[string]any) string {
	t.Helper()
	s, _ := req["audio_base64"].(string)
	b, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}
