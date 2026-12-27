package tgbot

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func badGateway(w http.ResponseWriter) bool {
	w.WriteHeader(http.StatusBadGateway)
	_, _ = w.Write([]byte(`{"ok":false,"error_code":502,"description":"Bad Gateway"}`))
	return true
}

func TestReplyOutlastsATelegramOutage(t *testing.T) {
	for name, fail := range map[string]func(w http.ResponseWriter) bool{
		"502": badGateway,
		"429 with a long wait": func(w http.ResponseWriter) bool {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"ok":false,"error_code":429,"parameters":{"retry_after":3600}}`))
			return true
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, nil)
			var keptAtReply atomic.Int64
			r.tg.setHook(func(w http.ResponseWriter, _ *http.Request, method string, n int) bool {
				switch {
				case method == "sendMessage" && n >= 2 && n <= 7: // 1 is the status message
					return fail(w)
				case method == "deleteMessage" && n <= 6:
					return fail(w)
				case method == "sendMessage" && n == 8:
					keptAtReply.Store(int64(r.tg.unconfirmed()))
				}
				return false
			})
			r.tg.push(friend, voice())
			r.start()
			r.settled()
			r.waitFor("only the text in the chat", func() bool {
				return slices.Equal(r.tg.visible(friend), []string{"Fixed text."})
			})
			if keptAtReply.Load() != 1 {
				t.Fatal("the update was confirmed before its reply")
			}
		})
	}
}

func TestDownloadOutlastsATelegramOutage(t *testing.T) {
	for _, broken := range []string{"getFile", "download"} {
		t.Run(broken, func(t *testing.T) {
			r := newRig(t, nil)
			r.tg.setHook(func(w http.ResponseWriter, _ *http.Request, method string, n int) bool {
				return method == broken && n <= 6 && badGateway(w)
			})
			r.tg.push(friend, voice())
			r.start()
			if got := r.oneReply().text(); got != "Fixed text." {
				t.Fatalf("reply = %q", got)
			}
			r.statusGone()
		})
	}
}

func TestLongReplyGoesOnFromTheUnsentPart(t *testing.T) {
	r := newRig(t, nil)
	text := strings.TrimSpace(strings.Repeat("alpha bravo ", 900))
	r.stt.status = answerJob(corrected("raw", text))
	r.tg.setHook(func(w http.ResponseWriter, _ *http.Request, method string, n int) bool {
		return method == "sendMessage" && n >= 3 && n <= 8 && badGateway(w) // part 2 of 3
	})
	r.tg.push(friend, voice())
	r.start()
	r.settled()
	r.statusGone()
	if got := r.tg.visible(friend); len(got) != 3 || strings.Join(got, " ") != text {
		t.Fatalf("%d parts in the chat, want each of 3 once", len(got))
	}
}

func TestTelegramOutageDuringACleanStop(t *testing.T) {
	for name, c := range map[string]struct {
		broken string
		outage time.Duration
	}{
		"reply":                                {"sendMessage", time.Minute},
		"reply, tries end during the drain":    {"sendMessage", 200 * time.Millisecond},
		"download":                             {"getFile", time.Minute},
		"download, tries end during the drain": {"getFile", 200 * time.Millisecond},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel() // each one waits for the whole drain time
			r := newRig(t, func(c *Config) { c.DrainTimeout = 3 * time.Second })
			r.bot.timing.tgOutage = c.outage
			g := gate(r.stt)
			var down atomic.Bool
			r.tg.setHook(func(w http.ResponseWriter, _ *http.Request, method string, _ int) bool {
				return method == c.broken && down.Load() && badGateway(w)
			})
			want := []string{"text job-1"}
			r.tg.push(friend, voice())
			if c.broken == "getFile" { // the second download starts when the first job ends
				want = append(want, "text job-2")
				r.tg.push(friend, voice())
			}
			r.start()
			r.waitJobs(1)
			r.waitFor("the temporary messages", func() bool { return len(r.tg.visible(friend)) == len(want) })
			down.Store(true)
			before := len(r.tg.made(c.broken))

			// The job ends after the stop began, so the outage and its limit do too.
			go func() {
				for !strings.Contains(r.log.String(), "bot stopping") {
					time.Sleep(time.Millisecond)
				}
				g.release()
			}()
			if err := r.stop(); err != nil {
				t.Fatal(err)
			}
			if len(r.tg.made(c.broken)) == before {
				t.Fatal("no call failed during the stop")
			}
			if n := r.tg.unconfirmed(); n != 1 || !strings.Contains(r.log.String(), "left_for_next_start=1") {
				t.Fatalf("%d unconfirmed updates, want 1; log:\n%s", n, r.log)
			}

			next := r.restarted()
			down.Store(false) // after the last request of the stopped bot
			next.bot.timing.tgOutage = time.Minute
			next.start()
			next.settled()
			if c.broken == "sendMessage" { // recognised once more
				want = []string{"text job-2"}
			}
			if got := r.tg.visible(friend); !slices.Equal(got, want) {
				t.Fatalf("visible after the next start = %q, want %q", got, want)
			}
		})
	}
}

func TestPermanentRefusalOfTheReplyEndsAtOnce(t *testing.T) {
	r := newRig(t, nil)
	r.tg.setHook(func(w http.ResponseWriter, _ *http.Request, method string, n int) bool {
		if method != "sendMessage" || n < 2 {
			return false
		}
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"ok":false,"error_code":403,"description":"Forbidden: bot was blocked by the user"}`))
		return true
	})
	r.tg.push(friend, voice())
	r.start()
	r.settled()
	if n := len(r.tg.replies()); n != 1 {
		t.Fatalf("%d attempts, want 1", n)
	}
	if log := r.log.String(); !strings.Contains(log, "reply_sent=false") || strings.Contains(log, "level=ERROR") {
		t.Fatalf("log:\n%s", log)
	}
}

// The reply is on its way when the drain time ends, and arrives in the grace time.
func TestReplyFinishedAfterTheDrainTimeIsConfirmed(t *testing.T) {
	r := newRig(t, func(c *Config) { c.DrainTimeout = 20 * time.Millisecond })
	r.bot.timing.grace = 5 * time.Second
	sending := make(chan struct{})
	r.tg.setHook(func(_ http.ResponseWriter, _ *http.Request, method string, n int) bool {
		if method == "sendMessage" && n == 2 {
			close(sending)
			r.waitFor("the stop", func() bool { return strings.Contains(r.log.String(), "bot stopping") })
			time.Sleep(200 * time.Millisecond) // longer than the drain time
		}
		return false
	})
	r.tg.push(friend, voice())
	r.start()
	<-sending
	if err := r.stop(); err != nil {
		t.Fatal(err)
	}
	if n := r.tg.unconfirmed(); n != 0 || !slices.Equal(r.tg.visible(friend), []string{"Fixed text."}) {
		t.Fatalf("%d unconfirmed updates, visible %q", n, r.tg.visible(friend))
	}
}

func TestTelegramOutageBeyondTheLimitIsLoggedAsALoss(t *testing.T) {
	for broken, want := range map[string]struct {
		line    string
		visible []string
	}{
		"sendMessage": {"reply lost", nil},
		"getFile":     {"recording lost", []string{textFailed}},
	} {
		t.Run(broken, func(t *testing.T) {
			t.Parallel()
			r := newRig(t, nil)
			r.patience = 30 * time.Second
			r.bot.timing.tgOutage = 2 * time.Second // the attempts below need about 20 ms
			r.tg.setHook(func(w http.ResponseWriter, _ *http.Request, method string, n int) bool {
				return method == broken && (broken == "getFile" || n >= 2) && badGateway(w)
			})
			r.tg.push(friend, voice())
			r.start()
			r.settled() // a chat that cannot be reached must not hold the others for ever
			if got := r.tg.visible(friend); !slices.Equal(got, want.visible) {
				t.Fatalf("visible = %q, want %q", got, want.visible)
			}
			if n := len(r.tg.made(broken)); n < 5 {
				t.Fatalf("%d attempts only", n)
			}
			if log := r.log.String(); strings.Count(log, "level=ERROR") != 1 || !strings.Contains(log, want.line) {
				t.Fatalf("the loss is not in the log as one error:\n%s", log)
			}
			r.noLeaks()
		})
	}
}

func TestReplyDoesNotWaitForTheStatusMessageToGo(t *testing.T) {
	r := newRig(t, nil)
	r.patience = 2 * time.Second // well under the limit for the deletion
	r.tg.setHook(func(w http.ResponseWriter, _ *http.Request, method string, _ int) bool {
		return method == "deleteMessage" && len(r.tg.replies()) == 0 && badGateway(w)
	})
	r.tg.push(friend, voice())
	r.start()
	r.settled()
	r.waitFor("only the text in the chat", func() bool {
		return slices.Equal(r.tg.visible(friend), []string{"Fixed text."})
	})
}

// Telegram takes every message and the bot never hears of it.
func TestLostAnswersOfTelegramGiveFewCopies(t *testing.T) {
	for kind, lose := range map[string]func(http.ResponseWriter, *http.Request){
		"connection": func(w http.ResponseWriter, _ *http.Request) { hangUp(w) },
		"timeout":    func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() },
	} {
		t.Run(kind, func(t *testing.T) {
			r := newRig(t, nil)
			r.patience = time.Minute
			r.bot.timing.tgOutage = 10 * time.Second // hundreds of attempts, if nothing else stopped them
			if kind == "timeout" {
				r.bot.tg.sendTimeout = 100 * time.Millisecond
			}
			r.tg.loseAnswer = func(w http.ResponseWriter, req *http.Request, text string) bool {
				if text != "Fixed text." {
					return false
				}
				lose(w, req)
				return true
			}
			r.tg.push(friend, voice())
			r.start()
			r.settled()
			copies := 0
			for _, text := range r.tg.visible(friend) {
				if text == "Fixed text." {
					copies++
				}
			}
			t.Logf("%d copies in the chat", copies)
			if copies < 1 || copies > 4 {
				t.Fatalf("%d copies in the chat, want 1 to 4", copies)
			}
			if log := r.log.String(); !strings.Contains(log, "reply lost") || !strings.Contains(log, "telegram sendMessage: "+kind) {
				t.Fatalf("the unknown outcome is not in the log:\n%s", log)
			}
			r.noLeaks()
		})
	}
}

func TestReplyArrivesAfterThreeBrokenAttempts(t *testing.T) {
	r := newRig(t, nil)
	r.tg.setHook(func(w http.ResponseWriter, _ *http.Request, method string, n int) bool {
		if method != "sendMessage" || n < 2 || n > 4 { // 1 is the status message
			return false
		}
		hangUp(w)
		return true
	})
	r.tg.push(friend, voice())
	r.start()
	r.settled()
	r.statusGone()
	if got := r.tg.visible(friend); !slices.Equal(got, []string{"Fixed text."}) {
		t.Fatalf("visible = %q, want the text once", got)
	}
}

// Refusals in between do not bring back the attempts already spent.
func TestRefusalsDoNotAddCopies(t *testing.T) {
	r := newRig(t, nil)
	r.tg.setHook(func(w http.ResponseWriter, _ *http.Request, method string, n int) bool {
		return method == "sendMessage" && n%2 == 0 && badGateway(w)
	})
	r.tg.loseAnswer = func(w http.ResponseWriter, _ *http.Request, _ string) bool {
		hangUp(w)
		return true
	}
	if parts, err := r.bot.send(t.Context(), time.Minute, friend, 0, "text"); err == nil || parts != 0 {
		t.Fatalf("send = %d, %v; want an error", parts, err)
	}
	if n := len(r.tg.visible(friend)); n != 4 {
		t.Fatalf("%d copies in the chat, want 4", n)
	}
}

type dialError struct{ timeout bool }

func (e dialError) Error() string   { return "no connection" }
func (e dialError) Timeout() bool   { return e.timeout }
func (e dialError) Temporary() bool { return true }

// Without a connection Telegram has seen nothing, so these attempts are not counted.
func TestReplyOutlastsAnOutageWithoutConnections(t *testing.T) {
	const outage = 10 // attempts, far more than after an unknown outcome
	for name, timeout := range map[string]bool{"refused": false, "timeout": true} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, nil)
			var dials atomic.Int32
			tr := r.bot.tg.client.Transport.(*http.Transport)
			dial := tr.DialContext
			tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
				if dials.Add(1) <= outage {
					return nil, &net.OpError{Op: "dial", Net: network, Err: dialError{timeout}}
				}
				return dial(ctx, network, addr)
			}
			if _, err := r.bot.send(t.Context(), time.Minute, friend, 0, "text"); err != nil {
				t.Fatal(err)
			}
			if got := r.tg.visible(friend); !slices.Equal(got, []string{"text"}) || dials.Load() != outage+1 {
				t.Fatalf("visible = %q after %d dials, want the text once after %d", got, dials.Load(), outage+1)
			}
		})
	}
}

// api.telegram.org speaks HTTP/2, where a connection outlives a broken request.
func TestLostAnswerOverHTTP2IsAnUnknownOutcome(t *testing.T) {
	ts := httptest.NewUnstartedServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 {
			t.Errorf("the request came over %s", r.Proto)
		}
		panic(http.ErrAbortHandler) // resets the stream
	}))
	ts.EnableHTTP2 = true
	ts.StartTLS()
	defer ts.Close()
	tg := newTelegram(ts.URL, NewSecret(testToken))
	tg.client.Transport.(*http.Transport).TLSClientConfig = ts.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	for range 2 { // over a new connection and over one in use
		_, err := tg.sendMessage(t.Context(), friend, "text", 0, false)
		if ce := asCallError(err); ce == nil || !ce.unsure {
			t.Fatalf("err = %v, want an unknown outcome", err)
		}
	}
}

func TestUnsureAttemptsFitIntoTheLimitOfAReply(t *testing.T) {
	d := defaultTiming
	total := callTimeout
	for i, p := range d.unsurePauses {
		if i > 0 && p <= d.unsurePauses[i-1] {
			t.Fatalf("pauses %v do not grow", d.unsurePauses)
		}
		total += p + callTimeout
	}
	if len(d.unsurePauses) != 3 || total >= d.tgOutage {
		t.Fatalf("%d attempts in %v, want 4 in less than %v", len(d.unsurePauses)+1, total, d.tgOutage)
	}
}
