package tgbot

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
)

func refuse(w http.ResponseWriter, code int, reason string) bool {
	w.WriteHeader(code)
	_, _ = fmt.Fprintf(w, `{"error":"secret words","error_code":%q,"limit_bytes":%d}`, reason, 7<<20)
	return true
}

func TestRestartedBotWaitsForItsJob(t *testing.T) {
	for name, local := range map[string]bool{"cloud": false, "local server": true} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, nil)
			if local {
				r.useLocalServer()
			}
			g := gate(r.stt)
			id := r.tg.push(friend, voice())
			r.start()
			r.waitFor("the running job", func() bool { return strings.Contains(strings.Join(r.stt.seen(), ","), "POST ,GET ") })
			if err := r.stop(); err != nil {
				t.Fatal(err)
			}
			files := len(r.tg.made("getFile"))

			next := r.restarted()
			g.release()
			next.start()
			next.settled()
			if got := next.answersTo(id); len(got) != 1 || got[0] != "text job-1" {
				t.Fatalf("answers = %q, want the text of the first job once", got)
			}
			if n := len(r.stt.submitted()); n != 1 {
				t.Fatalf("%d uploads, want 1", n)
			}
			if n := len(r.tg.made("getFile")); n != files {
				t.Fatal("the restarted bot asked for the file again")
			}
			next.noLeaks()
		})
	}
}

// However an upload ends, the recording gets one job and one answer.
func TestBrokenUploadMakesNoSecondJob(t *testing.T) {
	for name, c := range map[string]struct {
		breakIt func(*rig)
		uploads int
	}{
		"answer lost": {func(r *rig) {
			r.stt.lose = func(w http.ResponseWriter, _ int) bool { hangUp(w); return true }
		}, 1},
		"connection broken before the audio": {func(r *rig) {
			r.stt.submit = func(w http.ResponseWriter, n int) bool {
				if n <= 3 {
					hangUp(w)
				}
				return n <= 3
			}
		}, 4},
		"upload stalled": {func(r *rig) {
			r.stt.submit = func(w http.ResponseWriter, n int) bool {
				return n <= 2 && refuse(w, http.StatusRequestTimeout, "upload_stalled")
			}
		}, 3},
		"an older upload still open": {func(r *rig) {
			var n atomic.Int32
			r.stt.find = func(w http.ResponseWriter) bool {
				return n.Add(1) <= 3 && refuse(w, http.StatusConflict, "upload_in_progress")
			}
		}, 1},
		"download broken in the middle": {func(r *rig) {
			r.tg.setHook(func(w http.ResponseWriter, _ *http.Request, method string, n int) bool {
				if method != "download" || n > 2 {
					return false
				}
				w.Header().Set("Content-Length", fmt.Sprint(len(audioRaw)))
				_, _ = w.Write([]byte(audioRaw[:5]))
				_ = http.NewResponseController(w).Flush()
				hangUp(w)
				return true
			})
		}, 3},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, nil)
			c.breakIt(r)
			r.tg.push(friend, voice())
			r.start()
			if got := r.oneReply().text(); got != "Fixed text." {
				t.Fatalf("reply = %q", got)
			}
			r.stt.mu.Lock()
			jobs := len(r.stt.jobs)
			r.stt.mu.Unlock()
			if got := r.stt.submitted(); len(got) != c.uploads || jobs != 1 {
				t.Fatalf("%d uploads and %d jobs, want %d and 1", len(got), jobs, c.uploads)
			}
			r.noLeaks()
		})
	}
}

func TestRefusedUploadIsNotRepeated(t *testing.T) {
	for reason, c := range map[string]struct {
		code int
		want string
	}{
		"too_large":       {http.StatusRequestEntityTooLarge, tooBigText(7 << 20)},
		"queue_full":      {http.StatusTooManyRequests, textBusy},
		"key_reused":      {http.StatusUnprocessableEntity, textFailed},
		"bad_request":     {http.StatusBadRequest, textFailed},
		"length_required": {http.StatusLengthRequired, textFailed},
		"secret words":    {http.StatusBadRequest, textFailed},
	} {
		t.Run(reason, func(t *testing.T) {
			r := newRig(t, nil)
			r.useLocalServer()
			r.stt.submit = func(w http.ResponseWriter, _ int) bool { return refuse(w, c.code, reason) }
			r.tg.push(friend, voice())
			r.start()
			if got := r.oneReply().text(); got != c.want {
				t.Fatalf("reply = %q, want %q", got, c.want)
			}
			if n := len(r.stt.submitted()); n != 1 {
				t.Fatalf("%d uploads, want 1", n)
			}
			if left := r.tg.filesLeft(); len(left) != 0 {
				t.Fatalf("files left: %v", left)
			}
			r.noLeaks()
		})
	}
}

func TestRefusalComesBeforeTheAudioIsSent(t *testing.T) {
	stt := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { unauthorized(w) }))
	defer stt.Close()
	var read atomic.Int64
	body := closer{readerFunc(func(p []byte) (int, error) { read.Add(int64(len(p))); return len(p), nil }), func() error { return nil }}
	_, err := newSTT(stt.URL, Secret{}).create(t.Context(), jobRequest{key: "k"}, &sound{size: 300 << 20, body: body})
	if ce := asCallError(err); ce == nil || ce.code != http.StatusUnauthorized {
		t.Fatalf("err = %v", err)
	}
	if read.Load() != 0 {
		t.Fatalf("%d bytes were read for a refused upload", read.Load())
	}
}

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

func TestLargeFileIsStreamed(t *testing.T) {
	const size = 300 << 20
	r := newRig(t, func(c *Config) { c.MaxFile = size })
	r.useLocalServer()
	path := r.tg.store("videos/secret_path.mp4", nil)
	if err := os.Truncate(path, size); err != nil { // sparse: it takes no space on the disk
		t.Fatal(err)
	}
	r.tg.setHook(func(w http.ResponseWriter, _ *http.Request, method string, _ int) bool {
		if method == "getFile" {
			_, _ = fmt.Fprintf(w, `{"ok":true,"result":{"file_path":%q,"file_size":%d}}`, path, size)
		}
		return method == "getFile"
	})
	r.tg.push(friend, map[string]any{"audio": map[string]any{"file_id": "f", "file_size": size, "mime_type": "audio/mp4"}})

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	r.start()
	if got := r.oneReply().text(); got != "Fixed text." {
		t.Fatalf("reply = %q", got)
	}
	runtime.ReadMemStats(&after)
	if got := r.stt.submitted(); len(got) != 1 || got[0].size != size || got[0].contentType != "audio/mp4" {
		t.Fatalf("uploads = %+v", got)
	}
	// Everything ever allocated, by the fakes too: more than the most in use at once.
	allocated := after.TotalAlloc - before.TotalAlloc
	t.Logf("%d MB sent, %d KB allocated", size>>20, allocated>>10)
	if allocated > 32<<20 {
		t.Fatalf("%d MB allocated for a file of %d MB", allocated>>20, size>>20)
	}
	if left := r.tg.filesLeft(); len(left) != 0 {
		t.Fatalf("files left: %v", left)
	}
	r.noLeaks()
}

func TestRecordingStaysOnTheDiskOnlyForTheNextStart(t *testing.T) {
	r := newRig(t, nil)
	r.useLocalServer()
	r.stt.submit = func(w http.ResponseWriter, _ int) bool { w.WriteHeader(http.StatusServiceUnavailable); return true }
	r.tg.push(friend, voice())
	r.start()
	r.waitJobs(2)
	if err := r.stop(); err != nil {
		t.Fatal(err)
	}
	if left := r.tg.filesLeft(); len(left) != 1 || r.tg.unconfirmed() != 1 {
		t.Fatalf("files left: %v, unconfirmed updates: %d; want one of each", left, r.tg.unconfirmed())
	}
	r.stt.submit = nil
	next := r.restarted()
	next.start()
	next.settled()
	if left := r.tg.filesLeft(); len(left) != 0 {
		t.Fatalf("files left: %v", left)
	}
	next.noLeaks()
}

func TestUploadCutOffByTheStopKeepsTheFile(t *testing.T) {
	r := newRig(t, nil)
	r.useLocalServer()
	end := make(chan struct{})
	r.stt.submit = func(http.ResponseWriter, int) bool { <-end; return true }
	r.tg.push(friend, voice())
	r.start()
	r.waitJobs(1)
	err := r.stop()
	close(end)
	if err != nil {
		t.Fatal(err)
	}
	if left := r.tg.filesLeft(); len(left) != 1 || r.tg.unconfirmed() != 1 {
		t.Fatalf("files left: %v, unconfirmed updates: %d; want one of each", left, r.tg.unconfirmed())
	}
}

func TestKeyOfARecording(t *testing.T) {
	key := func(token string, chat, id int64, unique, language string) string {
		m := &message{ID: id}
		m.Chat.ID = chat
		return newJobRequest(NewSecret(token), m, &media{UniqueID: unique}, language).key
	}
	base := key(testToken, friend, 101, "u", "ru")
	if !regexp.MustCompile(`^[0-9a-f]{64}$`).MatchString(base) || base != key(testToken, friend, 101, "u", "ru") {
		t.Fatalf("key = %q, want the same 64 digits every time", base)
	}
	// A released bot has given this key to go-stt. Another one would send and recognize the
	// recording again after an upgrade or a way back.
	if want := "e664726041d097dbbc8b512577286b8a886a1e69a0427a4e5292dba13cb3b6af"; base != want {
		t.Fatalf("key = %s, want %s as in the releases before", base, want)
	}
	for name, other := range map[string]string{
		"token": key("2:other", friend, 101, "u", "ru"), "chat": key(testToken, friend2, 101, "u", "ru"),
		"message": key(testToken, friend, 102, "u", "ru"), "file": key(testToken, friend, 101, "v", "ru"),
		"language": key(testToken, friend, 101, "u", "en"),
	} {
		if other == base {
			t.Errorf("another %s gives the same key", name)
		}
	}
}

func TestContentType(t *testing.T) {
	for claimed, want := range map[string]string{
		"audio/ogg": "audio/ogg", "audio/ogg; codecs=opus": "audio/ogg", "Video/MP4": "video/mp4", "application/ogg": "application/ogg",
		"": "application/octet-stream", "text/html": "application/octet-stream", "audio/x\r\nX: y": "application/octet-stream",
	} {
		if got := contentType(claimed); got != want {
			t.Errorf("%q: %q, want %q", claimed, got, want)
		}
	}
}

func TestEmptyFileIsSentWithItsLength(t *testing.T) {
	r := newRig(t, nil)
	_, err := r.bot.stt.create(t.Context(), jobRequest{key: "k"}, &sound{body: io.NopCloser(bytes.NewReader(nil))})
	if err != nil {
		t.Fatal(err)
	}
	if got := r.stt.submitted(); len(got) != 1 || got[0].size != 0 {
		t.Fatalf("uploads = %+v", got)
	}
}
