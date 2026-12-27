package tgbot

import (
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// withFile brings a chat to the point where the file with the button is there.
func withFile(t *testing.T, local bool) (*rig, shownMessage) {
	t.Helper()
	r := newRig(t, allowBoth)
	if local {
		r.useLocalServer()
	}
	r.stt.status = answerJob(corrected("raw", "Secret words."))
	r.tg.push(friend, voice())
	r.start()
	r.settled()
	r.waitFor("the file alone", func() bool { return len(r.tg.inChat(friend)) == 1 })
	m := r.tg.inChat(friend)[0]
	if !m.file || !m.button {
		t.Fatalf("message = %+v, want a file with a button", m)
	}
	return r, m
}

func TestButtonSendsTheTextAsAMessage(t *testing.T) {
	for name, local := range map[string]bool{"cloud": false, "local server": true} {
		t.Run(name, func(t *testing.T) {
			r, file := withFile(t, local)
			r.tg.press(friend, file, nil)
			r.settled()
			got := r.tg.inChat(friend)
			if len(got) != 2 || got[1].file || got[1].text != "Secret words." || got[1].button {
				t.Fatalf("chat = %+v, want the file and a message with the text", got)
			}
			if got[0].button {
				t.Fatal("the button is still there")
			}
			sent := r.tg.made("sendMessage")
			if last := sent[len(sent)-1]; last.replyTo() != int64(file.id) {
				t.Fatalf("the message answers %d, want the file", last.replyTo())
			}
			if n := len(r.tg.made("answerCallbackQuery")); n != 1 {
				t.Fatalf("the press was answered %d times", n)
			}
			if left := r.tg.filesLeft(); local && len(left) != 0 {
				t.Fatalf("files left: %v", left)
			}
			r.noLeaks()
		})
	}
}

func TestBotAsksForButtonPresses(t *testing.T) {
	r := newRig(t, nil)
	r.start()
	r.waitFor("a poll", func() bool { return len(r.tg.made("getUpdates")) > 0 })
	got := r.tg.made("getUpdates")[0].params["allowed_updates"]
	if want := []any{"message", "callback_query"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("allowed_updates = %v, want %v", got, want)
	}
}

func TestSecondPressSendsNothing(t *testing.T) {
	r, file := withFile(t, false)
	r.tg.press(friend, file, nil)
	r.tg.press(friend, file, nil) // while the first is in work
	r.settled()
	r.tg.press(friend, file, nil) // made before the button went away
	r.settled()
	if got := r.tg.visible(friend); len(got) != 2 {
		t.Fatalf("%d messages, want the file and one message", len(got))
	}
	if n := len(r.tg.made("answerCallbackQuery")); n != 3 {
		t.Fatalf("%d answers to 3 presses", n)
	}
}

func TestPressOfAStrangerGetsNothing(t *testing.T) {
	for name, press := range map[string]func(*rig, shownMessage){
		"not on the list": func(r *rig, m shownMessage) { m.chat = stranger; r.tg.press(stranger, m, nil) },
		"another person":  func(r *rig, m shownMessage) { r.tg.press(friend2, m, nil) },
		"a group": func(r *rig, m shownMessage) {
			r.tg.press(friend, m, func(_, msg map[string]any) { msg["chat"].(map[string]any)["type"] = "group" })
		},
		"no message": func(r *rig, m shownMessage) {
			r.tg.press(friend, m, func(q, _ map[string]any) { delete(q, "message") })
		},
		"other data": func(r *rig, m shownMessage) {
			r.tg.press(friend, m, func(q, _ map[string]any) { q["data"] = "x" })
		},
	} {
		t.Run(name, func(t *testing.T) {
			r, file := withFile(t, false)
			files, messages := len(r.tg.made("getFile")), len(r.tg.made("sendMessage", "sendDocument"))
			press(r, file)
			r.settled()
			if len(r.tg.made("getFile")) != files || len(r.tg.made("sendMessage", "sendDocument")) != messages {
				t.Fatal("the press caused a download or a message")
			}
			if got := r.tg.made("answerCallbackQuery"); len(got) != 1 || got[0].text() != "" {
				t.Fatalf("answers = %+v, want one without a text", got)
			}
			r.noLeaks()
		})
	}
}

func TestOldFileIsExplained(t *testing.T) {
	inaccessible := func(_, msg map[string]any) { msg["date"] = 0; delete(msg, "document") }
	t.Run("alert", func(t *testing.T) {
		r, file := withFile(t, false)
		r.tg.press(friend, file, inaccessible)
		r.settled()
		got := r.tg.made("answerCallbackQuery")
		if len(got) != 1 || got[0].text() != textOldFile || got[0].params["show_alert"] != true || len(r.tg.visible(friend)) != 1 {
			t.Fatalf("answers = %+v", got)
		}
	})
	t.Run("the press is too old as well", func(t *testing.T) {
		r, file := withFile(t, false)
		r.tg.setHook(func(w http.ResponseWriter, _ *http.Request, method string, _ int) bool {
			if method != "answerCallbackQuery" {
				return false
			}
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"ok":false,"error_code":400,"description":"Bad Request: query is too old"}`))
			return true
		})
		r.tg.press(friend, file, inaccessible)
		r.settled()
		if got := r.tg.visible(friend); len(got) != 2 || got[1] != textOldFile {
			t.Fatalf("chat = %q", got)
		}
	})
}

func TestUnreadableFileKeepsTheButton(t *testing.T) {
	r, file := withFile(t, false)
	broken := true
	r.tg.setHook(func(w http.ResponseWriter, _ *http.Request, method string, _ int) bool {
		if method != "getFile" || !broken {
			return false
		}
		broken = false
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"ok":false,"error_code":400,"description":"Bad Request: wrong file_id"}`))
		return true
	})
	r.tg.press(friend, file, nil)
	r.settled()
	if got := r.tg.inChat(friend); len(got) != 2 || got[1].text != textUnreadFile || !got[0].button {
		t.Fatalf("chat = %+v, want an explanation and the button", got)
	}
	r.tg.press(friend, file, nil)
	r.settled()
	if got := r.tg.visible(friend); len(got) != 3 || got[2] != "Secret words." {
		t.Fatalf("chat = %q, want the text after the second press", got)
	}
	r.noLeaks()
}

func TestPressIsNotLostInACleanStop(t *testing.T) {
	r, file := withFile(t, false)
	r.tg.setHook(func(w http.ResponseWriter, _ *http.Request, method string, _ int) bool {
		return method == "getFile" && badGateway(w)
	})
	before := len(r.tg.made("getFile"))
	r.tg.press(friend, file, nil)
	r.waitFor("a failed read", func() bool { return len(r.tg.made("getFile")) > before })
	if err := r.stop(); err != nil {
		t.Fatal(err)
	}
	if n := r.tg.unconfirmed(); n != 1 {
		t.Fatalf("%d unconfirmed updates, want the press", n)
	}
	next := r.restarted()
	r.tg.setHook(nil)
	next.start()
	next.settled()
	if got := r.tg.visible(friend); !slices.Equal(got, []string{"Secret words.", "Secret words."}) {
		t.Fatalf("chat = %q", got)
	}
	next.noLeaks()
}

func TestPressIsAnsweredWhileAllWorkersAreBusy(t *testing.T) {
	r, file := withFile(t, false)
	g := gate(r.stt)
	r.tg.push(friend, voice())
	r.tg.push(friend2, voice())
	r.waitJobs(3)
	r.tg.press(friend, file, nil)
	r.waitFor("the text", func() bool { return strings.Count(strings.Join(r.tg.visible(friend), "|"), "Secret words.") == 2 })
	g.release()
	r.settled()
}

func TestPressesAreRememberedForAShortTime(t *testing.T) {
	p, now, id := newPresses(), time.Unix(1000, 0), buttonID{1, 2}
	if !p.begin(id, now) || p.begin(id, now.Add(time.Hour)) {
		t.Fatal("a press in work must hold back the next one")
	}
	p.end(id, now, true)
	if p.begin(id, now.Add(pressEvery-time.Second)) || !p.begin(id, now.Add(pressEvery)) {
		t.Fatal("want one text per minute at most")
	}
	p.end(id, now, false)
	if !p.begin(id, now) {
		t.Fatal("a press that sent nothing must not hold back the next one")
	}
	p.end(id, now, true)
	if p.begin(buttonID{3, 4}, now.Add(time.Hour)); len(p.done) != 1 {
		t.Fatalf("%d presses remembered, want the new one only", len(p.done))
	}
}
