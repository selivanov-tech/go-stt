package tgbot

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf16"
)

func TestRecordingsAreTranscribed(t *testing.T) {
	file := func(mime string) map[string]any {
		return map[string]any{"file_id": "f", "mime_type": mime, "file_name": "x.bin", "file_size": 10}
	}
	for name, content := range map[string]map[string]any{
		"voice":          voice(),
		"audio":          {"audio": file("audio/mpeg")},
		"video note":     {"video_note": map[string]any{"file_id": "f", "duration": 3, "length": 240}},
		"audio document": {"document": file("audio/x-wav")},
		"ogg document":   {"document": file("application/ogg")},
		"video":          {"video": file("video/mp4")},
		"mp4 document":   {"document": file("video/mp4")},
		"mov document":   {"document": file("video/quicktime")},
		"webm document":  {"document": file("video/webm")},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, nil)
			id := r.tg.push(friend, content)
			r.start()

			got := r.oneReply()
			if got.text() != "Fixed text." || got.chat() != friend || got.replyTo() != id {
				t.Fatalf("reply = %+v, want the corrected text as an answer to %d", got, id)
			}
			reqs := r.stt.submitted()
			if len(reqs) != 1 || reqs[0].correct != "true" || reqs[0].language != "ru" || reqs[0].audio != audioRaw {
				t.Fatalf("job request = %+v", reqs)
			}
		})
	}
}

func TestStatusMessageComesFirstAndGoesBeforeTheReply(t *testing.T) {
	r := newRig(t, nil)
	done := r.stt.status
	r.stt.status = func(w http.ResponseWriter, id string, n int) {
		if len(r.tg.made("sendChatAction")) == 0 { // the job lasts until "typing" is seen
			n = 1
		}
		done(w, id, n)
	}
	id := r.tg.push(friend, voice())
	r.start()
	r.oneReply()

	calls := r.tg.made("sendMessage", "sendChatAction", "deleteMessage")
	// Without "typing": a cancelled request may still reach the server after the reply.
	flow := r.tg.made("sendMessage", "sendDocument", "deleteMessage")
	first, last, beforeLast := calls[0], flow[len(flow)-1], flow[len(flow)-2]
	if first.text() != textStatus || first.replyTo() != id {
		t.Fatalf("first call = %+v, want the status as an answer to %d", first, id)
	}
	if !slices.ContainsFunc(calls, func(c apiCall) bool { return c.method == "sendChatAction" && c.params["action"] == "typing" }) {
		t.Fatal("no typing action")
	}
	if beforeLast.method != "deleteMessage" || beforeLast.params["message_id"] != float64(5001) || last.text() != "Fixed text." {
		t.Fatalf("the end of the flow = %+v, %+v; want delete, then the reply", beforeLast, last)
	}
}

func TestJobOutcomes(t *testing.T) {
	withStatus := func(status string) map[string]any {
		return map[string]any{"status": "done", "text": "raw text", "correction": map[string]any{"status": status}}
	}
	raw := "raw text\n\n" + textUncorrected
	for name, c := range map[string]struct {
		job  map[string]any
		want string
	}{
		"correction failed":      {withStatus("failed"), raw},
		"correction unavailable": {withStatus("unavailable"), raw},
		"correction unknown":     {withStatus("something new"), raw},
		"no correction field":    {map[string]any{"status": "done", "text": "raw text"}, raw},
		"done but empty":         {corrected("raw text", " "), raw},
		"no speech":              {map[string]any{"status": "done", "text": " ", "correction": map[string]any{"status": "skipped"}}, textNoSpeech},
		"job failed":             {map[string]any{"status": "failed", "error": "worker returned 500"}, textFailed},
		"gave up":                {map[string]any{"status": "failed", "error_code": "gave_up"}, textFailed},
		"unreadable":             {map[string]any{"status": "failed", "error_code": "unreadable_audio"}, textNoSound},
		"too long":               {map[string]any{"status": "failed", "error_code": "too_long", "limit_s": 9000}, tooLongText(9000 * time.Second)},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, nil)
			r.stt.status = answerJob(c.job)
			r.tg.push(friend, voice())
			r.start()
			if got := r.oneReply().text(); got != c.want {
				t.Fatalf("reply = %q, want %q", got, c.want)
			}
			r.statusGone()
		})
	}
}

func TestServiceQueueFull(t *testing.T) {
	r := newRig(t, nil)
	r.stt.submit = func(w http.ResponseWriter, _ int) bool {
		w.Header().Set("Retry-After", "5")
		w.WriteHeader(http.StatusTooManyRequests)
		return true
	}
	r.tg.push(friend, voice())
	r.start()
	if got := r.oneReply().text(); got != textBusy {
		t.Fatalf("reply = %q", got)
	}
	if n := len(r.stt.submitted()); n != 1 {
		t.Fatalf("%d submits, want 1", n)
	}
	r.statusGone()
}

func TestStoppingServiceIsWaitedOut(t *testing.T) {
	stopping := func(w http.ResponseWriter) {
		w.Header().Set("Retry-After", "5")
		w.WriteHeader(http.StatusServiceUnavailable)
	}
	t.Run("comes back", func(t *testing.T) {
		r := newRig(t, nil)
		r.stt.submit = func(w http.ResponseWriter, n int) bool {
			if n <= 3 {
				stopping(w)
			}
			return n <= 3
		}
		r.tg.push(friend, voice())
		r.start()
		if got := r.oneReply().text(); got != "Fixed text." {
			t.Fatalf("reply = %q", got)
		}
		if n := len(r.stt.submitted()); n != 4 {
			t.Fatalf("%d submits, want 4", n)
		}
		r.statusGone()
	})
	t.Run("stays away", func(t *testing.T) {
		t.Parallel()
		r := newRig(t, nil)
		r.bot.timing.sttOutage = shortOutage
		r.stt.submit = func(w http.ResponseWriter, _ int) bool { stopping(w); return true }
		r.tg.push(friend, voice())
		r.start()
		if got := r.oneReply().text(); got != textFailed {
			t.Fatalf("reply = %q", got)
		}
		if n := len(r.stt.submitted()); n < 2 {
			t.Fatalf("%d submits, want more; log:\n%s", n, r.log)
		}
	})
}

func TestProgressOfALongRecording(t *testing.T) {
	running := func(done, total int) func(http.ResponseWriter, string, int) {
		return func(w http.ResponseWriter, _ string, _ int) {
			_, _ = fmt.Fprintf(w, `{"status":"running","progress":{"done_s":%d,"total_s":%d}}`, done, total)
		}
	}
	r := newRig(t, nil)
	var state atomic.Pointer[func(http.ResponseWriter, string, int)]
	set := func(f func(http.ResponseWriter, string, int)) { state.Store(&f) }
	set(running(0, 7800))
	r.stt.status = func(w http.ResponseWriter, id string, n int) { (*state.Load())(w, id, n) }
	r.tg.push(friend, voice())
	r.start()
	for _, step := range []struct {
		done int
		want string
	}{
		{0, "🎧 Распознаю… Готово 0 мин из 2 ч 10 мин."},
		{2100, "🎧 Распознаю… Готово 35 мин из 2 ч 10 мин."},
		{7800, "🎧 Распознал, исправляю ошибки…"},
	} {
		set(running(step.done, 7800))
		r.waitFor(step.want, func() bool { return slices.Equal(r.tg.visible(friend), []string{step.want}) })
	}
	set(answerJob(corrected("a", "A.")))
	if got := r.oneReply().text(); got != "A." {
		t.Fatalf("reply = %q", got)
	}
	r.settled()
	r.statusGone()
	if got := r.tg.visible(friend); !slices.Equal(got, []string{"A."}) {
		t.Fatalf("chat = %q", got)
	}
}

func TestStatusMessageIsNotEditedTooOften(t *testing.T) {
	for name, refused := range map[string]bool{"taken": false, "refused with 429": true} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, nil)
			r.bot.timing.progressEvery = 100 * time.Millisecond
			r.stt.status = func(w http.ResponseWriter, _ string, n int) { // a new state with every answer
				if n < 300 {
					_, _ = fmt.Fprintf(w, `{"status":"running","progress":{"done_s":%d,"total_s":90000}}`, n*60)
					return
				}
				_ = json.NewEncoder(w).Encode(corrected("a", "A."))
			}
			r.tg.setHook(func(w http.ResponseWriter, _ *http.Request, method string, _ int) bool {
				if method != "editMessageText" || !refused {
					return false
				}
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte(`{"ok":false,"error_code":429,"parameters":{"retry_after":3600}}`))
				return true
			})
			began := time.Now()
			r.tg.push(friend, voice())
			r.start()
			if got := r.oneReply().text(); got != "A." {
				t.Fatalf("reply = %q", got)
			}
			most := int(time.Since(began) / r.bot.timing.progressEvery)
			if refused {
				most = 1
			}
			if n := len(r.tg.made("editMessageText")); n < 1 || n > most {
				t.Fatalf("%d edits in %v, want 1 to %d", n, time.Since(began), most)
			}
		})
	}
}

func TestLostJobIsSentAgainOnce(t *testing.T) {
	t.Run("second try works", func(t *testing.T) {
		r := newRig(t, nil)
		r.stt.status = func(w http.ResponseWriter, id string, _ int) {
			if id == "job-1" {
				r.stt.forget()
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_, _ = w.Write([]byte(`{"status":"done","text":"a","corrected_text":"A.","correction":{"status":"done"}}`))
		}
		r.tg.push(friend, voice())
		r.start()
		if got := r.oneReply().text(); got != "A." {
			t.Fatalf("reply = %q", got)
		}
		reqs := r.stt.submitted()
		if len(reqs) != 2 || reqs[1].audio != audioRaw {
			t.Fatalf("%d submits, want 2 with the same audio", len(reqs))
		}
	})
	t.Run("lost twice", func(t *testing.T) {
		r := newRig(t, nil)
		r.stt.status = func(w http.ResponseWriter, _ string, _ int) { r.stt.forget(); w.WriteHeader(http.StatusNotFound) }
		r.tg.push(friend, voice())
		r.start()
		if got := r.oneReply().text(); got != textFailed {
			t.Fatalf("reply = %q", got)
		}
		if n := len(r.stt.submitted()); n != 2 {
			t.Fatalf("%d submits, want 2", n)
		}
		r.statusGone()
	})
}

func TestShortServiceOutageIsWaitedOut(t *testing.T) {
	r := newRig(t, nil)
	done := answerJob(corrected("a", "A."))
	r.stt.status = func(w http.ResponseWriter, id string, n int) {
		if n <= 3 {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		done(w, id, n)
	}
	r.tg.push(friend, voice())
	r.start()
	if got := r.oneReply().text(); got != "A." {
		t.Fatalf("reply = %q", got)
	}
}

func TestServiceDown(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.bot.timing.sttOutage = shortOutage
	r.stt.Close()
	r.tg.push(friend, voice())
	r.start()
	if got := r.oneReply().text(); got != textFailed {
		t.Fatalf("reply = %q", got)
	}
	r.statusGone()
}

func TestJobTimeout(t *testing.T) {
	r := newRig(t, func(c *Config) { c.JobTimeout = 40 * time.Millisecond })
	r.stt.status = func(w http.ResponseWriter, _ string, _ int) { _, _ = w.Write([]byte(`{"status":"running"}`)) }
	r.tg.push(friend, voice())
	r.start()
	if got := r.oneReply().text(); got != textTimeout {
		t.Fatalf("reply = %q", got)
	}
	r.statusGone()
}

func withSTTToken(c *Config) { c.STTToken = NewSecret(testSTTToken) }

func TestSTTTokenIsSentWithEveryRequest(t *testing.T) {
	for name, c := range map[string]struct {
		change func(*Config)
		header string
	}{
		"token set": {withSTTToken, "Bearer " + testSTTToken},
		"no token":  {nil, ""},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, c.change)
			r.tg.push(friend, voice())
			r.start()
			if got := r.oneReply().text(); got != "Fixed text." {
				t.Fatalf("reply = %q", got)
			}
			// A search, one submit, then three status requests: queued, running, done.
			want := []string{"GET " + c.header, "POST " + c.header, "GET " + c.header, "GET " + c.header, "GET " + c.header}
			if got := r.stt.seen(); !slices.Equal(got, want) {
				t.Fatalf("requests = %q, want %q", got, want)
			}
		})
	}
}

func TestSTTUnauthorizedIsNotRetried(t *testing.T) {
	for name, c := range map[string]struct {
		setup    func(*fakeSTT)
		requests int
		err      string
	}{
		"on search": {func(f *fakeSTT) {
			f.find = func(w http.ResponseWriter) bool { unauthorized(w); return true }
		}, 1, "stt find: http 401"},
		"on submit": {func(f *fakeSTT) {
			f.submit = func(w http.ResponseWriter, _ int) bool { unauthorized(w); return true }
		}, 2, "stt submit: http 401"},
		"on status": {func(f *fakeSTT) {
			f.status = func(w http.ResponseWriter, _ string, _ int) { unauthorized(w) }
		}, 3, "stt job: http 401"},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, withSTTToken)
			c.setup(r.stt)
			r.tg.push(friend, voice())
			r.start()
			if got := r.oneReply().text(); got != textFailed {
				t.Fatalf("reply = %q", got)
			}
			r.statusGone()
			_ = r.stop()
			if got := r.stt.seen(); len(got) != c.requests {
				t.Fatalf("%d requests to go-stt, want %d", len(got), c.requests)
			}
			if log := r.log.String(); !strings.Contains(log, "outcome=stt_unauthorized") || !strings.Contains(log, c.err) {
				t.Fatalf("the log misses the state:\n%s", log)
			}
			r.noLeaks()
		})
	}
}

// refusedEarly checks that nothing was downloaded and go-stt was not called.
func (r *rig) refusedEarly() {
	r.t.Helper()
	if c := r.tg.made("getFile", "download"); len(c) != 0 {
		r.t.Fatalf("file calls: %+v", c)
	}
	if n := len(r.stt.submitted()); n != 0 {
		r.t.Fatalf("%d jobs submitted", n)
	}
}

func TestBigFileIsRefusedBeforeDownload(t *testing.T) {
	r := newRig(t, nil)
	r.tg.push(friend, map[string]any{"audio": map[string]any{"file_id": "f", "file_size": testMaxFile + 1}})
	r.start()
	if got := r.oneReply().text(); got != tooBigText(testMaxFile) {
		t.Fatalf("reply = %q", got)
	}
	r.refusedEarly()
}

func TestBigFileOfUnknownSize(t *testing.T) {
	unsized := map[string]any{"audio": map[string]any{"file_id": "f"}}
	t.Run("telegram refuses", func(t *testing.T) {
		r := newRig(t, nil)
		r.tg.setHook(func(w http.ResponseWriter, _ *http.Request, method string, _ int) bool {
			if method != "getFile" {
				return false
			}
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"ok":false,"error_code":400,"description":"Bad Request: file is too big"}`))
			return true
		})
		r.tg.push(friend, unsized)
		r.start()
		if got := r.oneReply().text(); got != tooBigText(testMaxFile) {
			t.Fatalf("reply = %q", got)
		}
		if len(r.tg.made("download")) != 0 || len(r.stt.submitted()) != 0 {
			t.Fatal("the file was downloaded or sent on")
		}
	})
	t.Run("download is cut off", func(t *testing.T) {
		r := newRig(t, nil)
		r.tg.setHook(func(w http.ResponseWriter, _ *http.Request, method string, _ int) bool {
			if method == "getFile" {
				_, _ = w.Write([]byte(`{"ok":true,"result":{"file_path":"a"}}`))
				return true
			}
			if method == "download" {
				w.(http.Flusher).Flush() // no Content-Length
				_, _ = w.Write(make([]byte, testMaxFile+1))
				return true
			}
			return false
		})
		r.tg.push(friend, unsized)
		r.start()
		if got := r.oneReply().text(); got != tooBigText(testMaxFile) {
			t.Fatalf("reply = %q", got)
		}
		if len(r.stt.submitted()) != 0 {
			t.Fatal("the file was sent on")
		}
	})
}

func TestAudioLengthLimit(t *testing.T) {
	limit := func(c *Config) { c.MaxAudio = 10 * time.Minute }
	for _, kind := range []string{"voice", "audio", "video", "video_note"} {
		t.Run(kind+" over", func(t *testing.T) {
			r := newRig(t, limit)
			r.tg.push(friend, map[string]any{kind: map[string]any{"file_id": "f", "duration": 601}})
			r.start()
			if got := r.oneReply().text(); got != "Запись слишком длинная: я принимаю до 10 минут. Пришлите её частями." {
				t.Fatalf("reply = %q", got)
			}
			r.refusedEarly()
		})
	}
	t.Run("at the limit", func(t *testing.T) {
		r := newRig(t, limit)
		r.tg.push(friend, map[string]any{"voice": map[string]any{"file_id": "f", "duration": 600}})
		r.start()
		if got := r.oneReply().text(); got != "Fixed text." {
			t.Fatalf("reply = %q", got)
		}
	})
}

func TestOtherMessagesGetHelp(t *testing.T) {
	for name, content := range map[string]map[string]any{
		"start command": {"text": "/start"},
		"picture":       {"document": map[string]any{"file_id": "f", "mime_type": "image/png"}},
		"photo":         {"photo": []any{map[string]any{"file_id": "f"}}},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, nil)
			r.tg.push(friend, content)
			r.start()
			if got := r.oneReply().text(); got != textHelp {
				t.Fatalf("reply = %q", got)
			}
			r.refusedEarly()
		})
	}
}

// settled waits until the bot has finished and confirmed every pushed update.
func (r *rig) settled() {
	r.t.Helper()
	r.waitFor("all updates", func() bool { return r.tg.unconfirmed() == 0 })
}

func TestStrangerIsRefusedAndNothingIsFetched(t *testing.T) {
	for name, change := range map[string]func(*Config){
		"not on the list": nil,
		"empty list":      func(c *Config) { c.AllowedChats = nil },
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, change)
			for range 3 {
				r.tg.push(stranger, voice())
			}
			r.start()
			r.settled()
			got := r.tg.made("sendMessage")
			if len(got) != 1 || got[0].chat() != stranger || got[0].text() != fmt.Sprintf(textRefusal, stranger) {
				t.Fatalf("messages = %+v, want one refusal with the chat's own id", got)
			}
			r.refusedEarly()
		})
	}
}

func TestStrangerIsRefusedAgainAfterAnHour(t *testing.T) {
	r := newRig(t, nil)
	var now atomic.Int64
	r.bot.now = func() time.Time { return time.Unix(now.Load(), 0) }
	r.start()
	for i, step := range []struct {
		at   time.Duration
		want int
	}{{0, 1}, {59 * time.Minute, 1}, {time.Hour, 2}} {
		now.Store(int64(step.at / time.Second))
		r.tg.push(stranger, voice())
		r.settled()
		if n := len(r.tg.made("sendMessage")); n != step.want {
			t.Fatalf("%d refusals after message %d, want %d", n, i+1, step.want)
		}
	}
	r.refusedEarly()
}

func TestRefusalThatFailedIsSentOnTheNextMessage(t *testing.T) {
	r := newRig(t, nil)
	r.tg.setHook(func(w http.ResponseWriter, _ *http.Request, method string, n int) bool {
		if method != "sendMessage" || n > 1 {
			return false
		}
		w.WriteHeader(http.StatusBadRequest) // final: other failures are tried again at once
		_, _ = w.Write([]byte(`{"ok":false}`))
		return true
	})
	r.start()
	r.tg.push(stranger, voice())
	r.settled()
	if got := r.tg.visible(stranger); len(got) != 0 {
		t.Fatalf("the first refusal arrived: %q", got)
	}
	for range 2 { // the first of them gets the refusal, the second is inside the hour
		r.tg.push(stranger, voice())
		r.settled()
	}
	if got := r.tg.visible(stranger); len(got) != 1 || got[0] != fmt.Sprintf(textRefusal, stranger) {
		t.Fatalf("visible = %q, want one refusal", got)
	}
	r.refusedEarly()
}

func TestGroupsAreIgnored(t *testing.T) {
	r := newRig(t, nil)
	// Even with the id of an allowed chat: only the private type counts.
	for _, kind := range []string{"group", "supergroup", "channel", ""} {
		r.tg.pushFrom(friend, kind, voice())
	}
	r.start()
	r.settled()
	if got := r.tg.made("sendMessage", "sendChatAction"); len(got) != 0 {
		t.Fatalf("the bot answered: %+v", got)
	}
	r.refusedEarly()
}

func TestTextComesAsAFile(t *testing.T) {
	note := "\n\n" + textUncorrected
	units := func(n int) string { return strings.Repeat("Ж", n) }
	for name, c := range map[string]struct {
		job     map[string]any
		want    string
		caption string
		button  bool
	}{
		"short":                {corrected("raw", "Fixed."), "Fixed.", "", true},
		"one message":          {corrected("raw", units(4096)), units(4096), "", true},
		"over one message":     {corrected("raw", units(4097)), units(4097), "", false},
		"emoji are two":        {corrected("raw", strings.Repeat("😀", 2049)), strings.Repeat("😀", 2049), "", false},
		"note still fits":      {map[string]any{"status": "done", "text": units(4096 - utf16Len(note))}, units(4096-utf16Len(note)) + note, textUncorrected, true},
		"note is too much":     {map[string]any{"status": "done", "text": units(4097 - utf16Len(note))}, units(4097-utf16Len(note)) + note, textUncorrected, false},
		"partly corrected":     {map[string]any{"status": "done", "text": "raw", "corrected_text": "Half.", "correction": map[string]any{"status": "partial", "parts_total": 4, "parts_failed": 1}}, "Half.\n\n" + textPartly, textPartly, true},
		"two and a half hours": {corrected("raw", units(140_000)), units(140_000), "", false},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, nil)
			r.stt.status = answerJob(c.job)
			id := r.tg.push(friend, voice())
			r.start()
			got := r.oneReply()
			if got.method != "sendDocument" || got.replyTo() != id || got.params["filename"] != "Расшифровка.txt" {
				t.Fatalf("reply by %s to %d as %v", got.method, got.replyTo(), got.params["filename"])
			}
			if got.text() != c.want {
				t.Fatalf("the file has %d characters, want %d", len([]rune(got.text())), len([]rune(c.want)))
			}
			if caption, _ := got.params["caption"].(string); caption != c.caption || got.button() != c.button {
				t.Fatalf("caption %q, button %v; want %q, %v", caption, got.button(), c.caption, c.button)
			}
			r.statusGone()
		})
	}
}

func utf16Len(s string) int { return len(utf16.Encode([]rune(s))) }

func TestMarkupInTheTextIsSentAsIs(t *testing.T) {
	r := newRig(t, nil)
	const text = "2*2 _snake_case <b>tag</b> [link](x) `code` & \\ #tag"
	r.stt.status = answerJob(corrected("raw", text))
	r.tg.push(friend, voice())
	r.start()
	if got := r.oneReply().text(); got != text {
		t.Fatalf("reply = %q, want it unchanged", got)
	}
	for _, c := range r.tg.made("sendMessage", "sendDocument") {
		for _, key := range []string{"parse_mode", "entities", "caption_entities"} {
			if _, ok := c.params[key]; ok {
				t.Fatalf("%s has %s", c.method, key)
			}
		}
	}
}

func TestReplySurvivesTelegramErrors(t *testing.T) {
	r := newRig(t, nil)
	failed := 0
	r.tg.setHook(func(w http.ResponseWriter, _ *http.Request, method string, n int) bool {
		if method != "sendDocument" || n > 2 {
			return false
		}
		failed++
		w.WriteHeader([]int{http.StatusTooManyRequests, http.StatusBadGateway}[n-1])
		_, _ = w.Write([]byte(`{"ok":false}`))
		return true
	})
	r.tg.push(friend, voice())
	r.start()
	r.waitFor("a handled message", func() bool { return strings.Contains(r.log.String(), "reply_sent=true") })
	got := r.tg.replies()
	if len(got) != 3 || got[2].text() != "Fixed text." {
		t.Fatalf("attempts = %+v, want the third to pass", got)
	}
}

func TestRejectedTokenEndsTheBot(t *testing.T) {
	r := newRig(t, nil)
	r.tg.setHook(func(w http.ResponseWriter, _ *http.Request, _ string, _ int) bool {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"ok":false,"error_code":401,"description":"Unauthorized"}`))
		return true
	})
	err := r.bot.Run(t.Context())
	if err == nil || !strings.Contains(err.Error(), "getUpdates: http 401") || strings.Contains(err.Error(), testToken) {
		t.Fatalf("err = %v", err)
	}
}

func TestPollingGoesOnAfterErrors(t *testing.T) {
	r := newRig(t, nil)
	r.tg.setHook(func(w http.ResponseWriter, _ *http.Request, method string, n int) bool {
		if method != "getUpdates" || n > 3 {
			return false
		}
		w.WriteHeader([]int{http.StatusConflict, http.StatusInternalServerError, http.StatusTooManyRequests}[n-1])
		_, _ = w.Write([]byte(`{"ok":false}`))
		return true
	})
	r.tg.push(friend, voice())
	r.start()
	if got := r.oneReply().text(); got != "Fixed text." {
		t.Fatalf("reply = %q", got)
	}
}

func TestUpdateOfUnexpectedShapeIsSkipped(t *testing.T) {
	r := newRig(t, nil)
	r.tg.push(friend, map[string]any{"voice": "not an object"})
	r.tg.push(friend, voice())
	r.start()
	if got := r.oneReply().text(); got != "Fixed text." {
		t.Fatalf("reply = %q", got)
	}
}

// noLeaks fails if the log holds the token, a URL or anything about the user.
func (r *rig) noLeaks() {
	r.t.Helper()
	log := r.log.String()
	for _, s := range []string{
		testToken, "TEST-token", testSTTToken, "stt-TEST", "Bearer", "/bot", "://", "127.0.0.1", "secret_path", "secret_file", "secret_username",
		"Secretname", "secret words", "Secret words", fmt.Sprint(friend), fmt.Sprint(stranger), audioRaw,
	} {
		if strings.Contains(log, s) {
			r.t.Errorf("the log contains %q", s)
		}
	}
	if r.t.Failed() {
		r.t.Logf("log:\n%s", log)
	}
}

func TestLogsHoldNoPrivateData(t *testing.T) {
	r := newRig(t, nil)
	r.stt.status = answerJob(corrected("secret words", "Secret words."))
	doc := voice()["voice"].(map[string]any)
	doc["file_name"] = "secret_file.ogg"
	r.tg.push(friend, map[string]any{"document": doc, "caption": "secret words"})
	r.tg.push(friend, map[string]any{"text": "secret words"})
	r.tg.push(stranger, voice())
	r.start()
	r.settled()
	r.waitFor("both messages", func() bool { return strings.Count(r.log.String(), "message handled") == 2 })
	_ = r.stop()
	if !strings.Contains(r.log.String(), "outcome=corrected") || !strings.Contains(r.log.String(), "chat refused") {
		t.Fatalf("the log misses the expected lines:\n%s", r.log)
	}
	r.noLeaks()
}

// transportErrorLogged accepts a timeout as well: on a busy machine one of the many
// attempts can end in a connection that stands still, and the log holds the last error.
var transportErrorLogged = regexp.MustCompile(`err="(telegram|stt) \w+: (connection|timeout)"`)

func TestTransportErrorsDoNotLeak(t *testing.T) {
	for _, broken := range []string{"getUpdates", "getFile", "download", "sendMessage", "sendDocument", "deleteMessage"} {
		t.Run(broken, func(t *testing.T) {
			t.Parallel()
			r := newRig(t, nil)
			r.bot.timing.tgOutage, r.bot.timing.replyLimit = shortOutage, shortOutage
			var broke atomic.Int32
			r.tg.setHook(func(w http.ResponseWriter, _ *http.Request, method string, n int) bool {
				if method != broken || (broken == "getUpdates" && n > 2) {
					return false
				}
				broke.Add(1)
				hangUp(w)
				return true
			})
			r.tg.push(friend, voice())
			r.start()
			r.waitFor("a handled message", func() bool { return strings.Contains(r.log.String(), "message handled") })
			_ = r.stop()
			if broke.Load() == 0 || !transportErrorLogged.MatchString(r.log.String()) {
				t.Fatalf("the forced error is not in the log:\n%s", r.log)
			}
			r.noLeaks()
		})
	}
	for op, breakIt := range map[string]func(*fakeSTT, func(http.ResponseWriter)){
		"stt find": func(f *fakeSTT, hangUp func(http.ResponseWriter)) {
			f.find = func(w http.ResponseWriter) bool { hangUp(w); return true }
		},
		"stt submit": func(f *fakeSTT, hangUp func(http.ResponseWriter)) {
			f.submit = func(w http.ResponseWriter, _ int) bool { hangUp(w); return true }
		},
		"stt job": func(f *fakeSTT, hangUp func(http.ResponseWriter)) {
			f.status = func(w http.ResponseWriter, _ string, _ int) { hangUp(w) }
		},
	} {
		t.Run(op, func(t *testing.T) {
			t.Parallel()
			r := newRig(t, withSTTToken)
			r.bot.timing.sttOutage = shortOutage
			var broke atomic.Int32
			breakIt(r.stt, func(w http.ResponseWriter) { broke.Add(1); hangUp(w) })
			r.tg.push(friend, voice())
			r.start()
			r.oneReply()
			_ = r.stop()
			if broke.Load() == 0 || !transportErrorLogged.MatchString(r.log.String()) {
				t.Fatalf("the forced error is not in the log:\n%s", r.log)
			}
			r.noLeaks()
		})
	}
}

func TestRedirectIsNotFollowed(t *testing.T) {
	r := newRig(t, nil)
	var followed atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { followed.Add(1) }))
	defer other.Close()
	r.tg.setHook(func(w http.ResponseWriter, req *http.Request, method string, _ int) bool {
		if method != "download" {
			return false
		}
		http.Redirect(w, req, other.URL+"/elsewhere", http.StatusFound)
		return true
	})
	r.tg.push(friend, voice())
	r.start()
	if got := r.oneReply().text(); got != textFailed {
		t.Fatalf("reply = %q", got)
	}
	if followed.Load() != 0 {
		t.Fatal("the redirect was followed")
	}
}

func TestNothingIsWrittenToDisk(t *testing.T) {
	r := newRig(t, nil)
	dir := t.TempDir()
	for _, v := range []string{"TMPDIR", "HOME", "XDG_CACHE_HOME"} {
		t.Setenv(v, dir)
	}
	t.Chdir(dir)
	r.tg.push(friend, voice())
	r.start()
	r.oneReply()
	_ = r.stop()
	_ = filepath.WalkDir(dir, func(path string, _ fs.DirEntry, _ error) error {
		if path != dir {
			t.Errorf("found %s", path)
		}
		return nil
	})
}
