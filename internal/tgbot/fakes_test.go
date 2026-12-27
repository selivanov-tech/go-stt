package tgbot

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	friend   = int64(700100200)
	friend2  = int64(700100201)
	stranger = int64(800300400)
	audioRaw = "OggS fake audio bytes"

	testMaxFile = int64(20 << 20)
)

// apiCall is one request the fake Telegram got.
type apiCall struct {
	method string
	params map[string]any
}

func (c apiCall) text() string { s, _ := c.params["text"].(string); return s }
func (c apiCall) chat() int64  { f, _ := c.params["chat_id"].(float64); return int64(f) }

// button says whether the message has one.
func (c apiCall) button() bool { return c.params["reply_markup"] != nil }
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
	local   string         // files directory of a local server; empty for the cloud
	shown   []shownMessage // what the users see from the bot now
	// Like Telegram: updates below the highest offset are gone, the rest comes again.
	confirmed  int
	lastOffset int
	lastPoll   time.Time
	// hook may answer a call instead of the fake; n counts calls of that method from 1.
	hook func(w http.ResponseWriter, r *http.Request, method string, n int) bool
	// loseAnswer may keep back the answer to a message that is already in the chat.
	loseAnswer func(w http.ResponseWriter, r *http.Request, text string) bool
}

type shownMessage struct {
	id     int
	chat   int64
	text   string // of a file: what is in it
	file   bool
	button bool
}

// sameOffsetGap stands for Telegram's 0.5 s: the same offset sooner gets one update.
const sameOffsetGap = 5 * time.Millisecond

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
	if method == "sendDocument" {
		call.params = readForm(r)
	} else {
		_ = json.NewDecoder(r.Body).Decode(&call.params)
	}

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
		limit, _ := call.params["limit"].(float64)
		pending := []map[string]any{}
		f.mu.Lock()
		if int(offset) == f.lastOffset && time.Since(f.lastPoll) < sameOffsetGap {
			limit = 1
		}
		f.lastOffset, f.lastPoll = int(offset), time.Now()
		f.confirmed = max(f.confirmed, int(offset))
		for _, u := range f.updates {
			if u["update_id"].(int) >= f.confirmed && len(pending) < int(limit) {
				pending = append(pending, u)
			}
		}
		f.mu.Unlock()
		if len(pending) == 0 {
			time.Sleep(5 * time.Millisecond) // stands in for the long poll
		}
		ok(pending)
	case "sendMessage", "sendDocument":
		f.mu.Lock()
		f.nextID++
		id := f.nextID
		f.shown = append(f.shown, shownMessage{id: id, chat: call.chat(), text: call.text(), file: method == "sendDocument", button: call.button()})
		lose := f.loseAnswer
		f.mu.Unlock()
		if lose != nil && lose(w, r, call.text()) {
			return
		}
		ok(map[string]any{"message_id": id})
	case "editMessageText", "editMessageReplyMarkup", "deleteMessage":
		id, _ := call.params["message_id"].(float64)
		f.mu.Lock()
		i := slices.IndexFunc(f.shown, func(m shownMessage) bool { return m.id == int(id) && m.chat == call.chat() })
		switch {
		case i < 0:
		case method == "deleteMessage":
			f.shown = slices.Delete(f.shown, i, i+1)
		case method == "editMessageReplyMarkup":
			f.shown[i].button = call.button()
		default:
			f.shown[i].text = call.text()
		}
		f.mu.Unlock()
		if i < 0 {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"ok":false,"error_code":400,"description":"Bad Request: message not found"}`))
			return
		}
		ok(true)
	case "getFile":
		name, content := "voice/secret_path.oga", f.file
		if id, ok := strings.CutPrefix(fmt.Sprint(call.params["file_id"]), "sent-"); ok { // a file of the bot
			name = "documents/secret_path-" + id + ".txt"
			f.mu.Lock()
			for _, m := range f.shown {
				if fmt.Sprint(m.id) == id {
					content = []byte(textMark + m.text)
				}
			}
			f.mu.Unlock()
		}
		if f.local != "" {
			name = f.store(name, content)
		}
		ok(map[string]any{"file_id": "f", "file_path": name, "file_size": len(content)})
	case "download":
		if f.local != "" { // a local server has no such path
			w.WriteHeader(http.StatusNotFound)
			return
		}
		content := f.file
		if _, id, ok := strings.Cut(r.URL.Path, "documents/secret_path-"); ok {
			f.mu.Lock()
			for _, m := range f.shown {
				if fmt.Sprintf("%d.txt", m.id) == id {
					content = []byte(textMark + m.text)
				}
			}
			f.mu.Unlock()
		}
		_, _ = w.Write(content)
	default:
		ok(true)
	}
}

// readForm reads the form of sendDocument like the JSON of the other methods. The file
// without its UTF-8 mark becomes "text", so tests can treat it like a message.
func readForm(r *http.Request) map[string]any {
	params := map[string]any{}
	if err := r.ParseMultipartForm(1 << 20); err != nil {
		return params
	}
	for name, values := range r.MultipartForm.Value {
		var v any
		if json.Unmarshal([]byte(values[0]), &v) != nil {
			v = values[0]
		}
		params[name] = v
	}
	for name, files := range r.MultipartForm.File {
		f, err := files[0].Open()
		if err != nil {
			continue
		}
		data, _ := io.ReadAll(f)
		_ = f.Close()
		if text, ok := bytes.CutPrefix(data, []byte("\xef\xbb\xbf")); ok && name == "document" {
			params["text"], params["filename"] = string(text), files[0].Filename
		}
	}
	return params
}

// store puts a file where a local server keeps it and returns its path.
func (f *fakeTelegram) store(name string, content []byte) string {
	path := filepath.Join(f.local, testToken, name)
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		panic(err)
	}
	if err := os.WriteFile(path, content, 0o640); err != nil {
		panic(err)
	}
	return path
}

// useLocalServer turns the fake into a local Bot API server and tells the bot.
func (r *rig) useLocalServer() {
	r.tg.local = r.t.TempDir()
	r.bot.cfg.LocalAPIURL, r.bot.cfg.LocalAPIDir = r.tg.URL, r.tg.local
	r.bot.tg.client, r.bot.tg.files = newLocalHTTPClient(), r.tg.local
}

// filesLeft returns the files on the disk of the local server.
func (f *fakeTelegram) filesLeft() []string {
	var out []string
	_ = filepath.WalkDir(f.local, func(path string, d fs.DirEntry, err error) error {
		if err == nil && d.Type().IsRegular() {
			name, _ := filepath.Rel(filepath.Join(f.local, testToken), path)
			out = append(out, name)
		}
		return nil
	})
	return out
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

// press queues a press of the button under a file the bot has sent.
func (f *fakeTelegram) press(from int64, m shownMessage, change func(query, message map[string]any)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	msg := map[string]any{
		"message_id": m.id, "date": 1700000000,
		"chat":     map[string]any{"id": m.chat, "type": "private", "first_name": "Secretname"},
		"document": map[string]any{"file_id": fmt.Sprintf("sent-%d", m.id), "file_name": "secret_file.txt"},
	}
	query := map[string]any{
		"id": "77", "data": buttonData, "message": msg,
		"from": map[string]any{"id": from, "username": "secret_username"},
	}
	if change != nil {
		change(query, msg)
	}
	f.updates = append(f.updates, map[string]any{"update_id": 9001 + len(f.updates), "callback_query": query})
}

// inChat returns what the bot has in a chat now.
func (f *fakeTelegram) inChat(chat int64) []shownMessage {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []shownMessage
	for _, m := range f.shown {
		if m.chat == chat {
			out = append(out, m)
		}
	}
	return out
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

// visible returns the texts the bot has in a chat now, in order.
func (f *fakeTelegram) visible(chat int64) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, m := range f.shown {
		if m.chat == chat {
			out = append(out, m.text)
		}
	}
	return out
}

// unconfirmed returns how many updates Telegram still keeps for the bot.
func (f *fakeTelegram) unconfirmed() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, u := range f.updates {
		if u["update_id"].(int) >= f.confirmed {
			n++
		}
	}
	return n
}

func isTemporary(text string) bool { return strings.HasPrefix(text, "🎧") || text == textQueued }

// replies are the messages sent to the user without the temporary ones.
func (f *fakeTelegram) replies() []apiCall {
	var out []apiCall
	for _, c := range f.made("sendMessage", "sendDocument") {
		if !isTemporary(c.text()) {
			out = append(out, c)
		}
	}
	return out
}

// upload is one POST /v1/jobs the fake go-stt got.
type upload struct {
	key, language, correct, contentType string
	size                                int64
	audio                               string // empty when it is refused, over 1 MB or cut off
}

// fakeSTT follows the API contract of go-stt.
type fakeSTT struct {
	*httptest.Server
	mu      sync.Mutex
	uploads []upload
	jobs    map[string]string // key to job id
	polls   int
	auth    []string                                // "METHOD Authorization" of every request, in order
	find    func(w http.ResponseWriter) bool        // may answer a search by key itself
	submit  func(w http.ResponseWriter, n int) bool // may answer the n-th submit itself, before the audio
	status  func(w http.ResponseWriter, id string, n int)
	lose    func(w http.ResponseWriter, n int) bool // may keep back the answer to a job just made
}

func newFakeSTT(t *testing.T) *fakeSTT {
	f := &fakeSTT{jobs: map[string]string{}}
	f.status = answerJob(corrected("raw text", "Fixed text."))
	f.Server = httptest.NewServer(f)
	t.Cleanup(f.Close)
	return f
}

func (f *fakeSTT) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	key := r.Header.Get("Idempotency-Key")
	f.mu.Lock()
	f.auth = append(f.auth, r.Method+" "+strings.Join(r.Header.Values("Authorization"), ","))
	known := f.jobs[key]
	f.mu.Unlock()
	if r.URL.Path == "/v1/jobs" && r.Method == http.MethodGet {
		switch {
		case f.find != nil && f.find(w):
		case known == "":
			http.Error(w, `{"error":"job not found"}`, http.StatusNotFound)
		default:
			_, _ = fmt.Fprintf(w, `{"job_id":%q,"status":"running"}`, known)
		}
		return
	}
	if r.URL.Path == "/v1/jobs" {
		q := r.URL.Query()
		f.mu.Lock()
		f.uploads = append(f.uploads, upload{key: key, language: q.Get("language"), correct: q.Get("correct"),
			contentType: r.Header.Get("Content-Type"), size: r.ContentLength})
		n := len(f.uploads)
		f.mu.Unlock()
		if f.submit != nil && f.submit(w, n) {
			return
		}
		if known != "" {
			_, _ = fmt.Fprintf(w, `{"job_id":%q,"status":"running"}`, known)
			return
		}
		var head bytes.Buffer
		if r.ContentLength <= 1<<20 {
			_, _ = io.Copy(&head, r.Body)
		} else if n, _ := io.Copy(io.Discard, r.Body); n != r.ContentLength {
			return
		}
		if r.ContentLength < 0 || r.ContentLength <= 1<<20 && int64(head.Len()) != r.ContentLength {
			return // cut off: no job
		}
		id := fmt.Sprintf("job-%d", n)
		f.mu.Lock()
		f.uploads[n-1].audio = head.String()
		f.jobs[key] = id
		f.mu.Unlock()
		if f.lose != nil && f.lose(w, n) {
			return
		}
		w.WriteHeader(http.StatusAccepted)
		_, _ = fmt.Fprintf(w, `{"job_id":%q,"status":"queued"}`, id)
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
	rec := &idWriter{ResponseWriter: w, id: id}
	f.status(rec, id, n)
}

// idWriter adds the job id, which every answer of go-stt has, to the answers of a test.
type idWriter struct {
	http.ResponseWriter
	id string
}

func (w *idWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *idWriter) Write(p []byte) (int, error) {
	if rest, ok := bytes.CutPrefix(p, []byte("{")); ok {
		_, err := fmt.Fprintf(w.ResponseWriter, `{"job_id":%q,%s`, w.id, rest)
		return len(p), err
	}
	return w.ResponseWriter.Write(p)
}

// forget loses every job, as a restart without a durable store does.
func (f *fakeSTT) forget() {
	f.mu.Lock()
	defer f.mu.Unlock()
	clear(f.jobs)
}

func (f *fakeSTT) submitted() []upload {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.uploads)
}

// seen returns the method and Authorization header of every request.
func (f *fakeSTT) seen() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.auth)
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

// hangUp breaks the connection instead of answering.
func hangUp(w http.ResponseWriter) {
	if c, _, err := http.NewResponseController(w).Hijack(); err == nil {
		_ = c.Close()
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
	// patience is how long waitFor waits. It only ends a hang: even a connection to this
	// machine can take seconds when it is busy.
	patience time.Duration
}

func newRig(t *testing.T, change func(*Config)) *rig {
	t.Helper()
	r := &rig{t: t, tg: newFakeTelegram(t), stt: newFakeSTT(t), log: &syncBuffer{}, patience: time.Minute}
	cfg := Config{
		Token:        NewSecret(testToken),
		AllowedChats: []int64{friend},
		STTURL:       r.stt.URL,
		MaxFile:      testMaxFile,
		Language:     "ru",
		Workers:      2,
		QueuePerChat: 10,
		QueueTotal:   30,
		DrainTimeout: 50 * time.Millisecond,
		JobTimeout:   time.Minute,
	}
	if change != nil {
		change(&cfg)
	}
	r.bot = newBot(cfg, slog.New(slog.NewTextHandler(r.log, nil)), r.tg.URL)
	r.bot.timing = testTiming()
	return r
}

// shortOutage is for tests in which the other side never comes back. Every such test has
// to wait for it, so they run side by side.
const shortOutage = 2 * time.Second

func testTiming() timing {
	return timing{
		longPoll:      time.Second,
		backoffMin:    time.Millisecond,
		backoffMax:    5 * time.Millisecond,
		retryBase:     time.Millisecond,
		typingEvery:   5 * time.Millisecond,
		progressEvery: 20 * time.Millisecond,
		pollPause:     2 * sameOffsetGap,
		jobPoll:       2 * time.Millisecond,
		pauseMax:      10 * time.Millisecond,
		floodPause:    20 * time.Millisecond,
		tgOutage:      time.Minute,
		replyLimit:    time.Minute,
		unsurePauses:  []time.Duration{time.Millisecond, 2 * time.Millisecond, 4 * time.Millisecond},
		sttOutage:     time.Minute,
		confirmLimit:  30 * time.Second,
		grace:         5 * time.Second,
	}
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
			case <-time.After(time.Minute):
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
	if !slices.ContainsFunc(r.tg.made("sendMessage", "editMessageText"), func(c apiCall) bool { return c.text() == textStatus }) {
		r.t.Fatal("no status message was shown")
	}
	r.tg.mu.Lock()
	defer r.tg.mu.Unlock()
	for _, m := range r.tg.shown {
		if isTemporary(m.text) {
			r.t.Fatalf("a temporary message is still there: %q", m.text)
		}
	}
}

func voice() map[string]any {
	return map[string]any{"voice": map[string]any{"file_id": "f", "mime_type": "audio/ogg", "duration": 12, "file_size": len(audioRaw)}}
}
