package tgbot

import (
	"strings"
	"testing"
	"time"
	"unicode"
	"unicode/utf16"
	"unicode/utf8"
)

func TestSplitMessagePlaces(t *testing.T) {
	cases := []struct {
		name, text string
		limit      int
		want       []string
	}{
		{"fits", " hello \n", 10, []string{"hello"}},
		{"empty", " \n ", 10, nil},
		{"line first", "one two\nthree. four five", 18, []string{"one two\nthree.", "four five"}},
		{"line end", "aaaa bbbb\ncc dddd", 14, []string{"aaaa bbbb", "cc dddd"}},
		{"space", "aaaa bbbb cccc", 10, []string{"aaaa bbbb", "cccc"}},
		{"long word", "abcdefghij", 4, []string{"abcd", "efgh", "ij"}},
		{"emoji on the edge", "aaa😀bbb", 4, []string{"aaa", "😀bb", "b"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := splitMessage(c.text, c.limit)
			if strings.Join(got, "|") != strings.Join(c.want, "|") {
				t.Fatalf("got %q, want %q", got, c.want)
			}
		})
	}
}

func FuzzSplitMessage(f *testing.F) {
	f.Add("Привет, мир. Это 😀 проверка\nдлинного текста", 7)
	f.Add("\xff\xfe ab", 1)
	f.Fuzz(func(t *testing.T, text string, limit int) {
		if limit < 2 || limit > 5000 || !utf8.ValidString(text) {
			t.Skip()
		}
		noSpace := func(s string) string {
			return strings.Map(func(r rune) rune {
				if unicode.IsSpace(r) {
					return -1
				}
				return r
			}, s)
		}
		parts := splitMessage(text, limit)
		for _, p := range parts {
			if n := len(utf16.Encode([]rune(p))); n == 0 || n > limit || !utf8.ValidString(p) {
				t.Fatalf("bad part of %d units for limit %d", n, limit)
			}
		}
		if noSpace(strings.Join(parts, "")) != noSpace(text) {
			t.Fatal("text was lost or changed")
		}
	})
}

func TestTooLongText(t *testing.T) {
	for limit, want := range map[time.Duration]string{
		time.Minute:       "до 1 минуты.",
		10 * time.Minute:  "до 10 минут.",
		11 * time.Minute:  "до 11 минут.",
		21 * time.Minute:  "до 21 минуты.",
		90 * time.Second:  "до 90 секунд.",
		121 * time.Second: "до 121 секунды.",
	} {
		if got := tooLongText(limit); !strings.Contains(got, want) {
			t.Errorf("%v: %q does not contain %q", limit, got, want)
		}
	}
}

func TestRefusalsOncePerHourAndBounded(t *testing.T) {
	r, now := newRefusals(), time.Unix(0, 0)
	due := func(chat int64, now time.Time) bool { // a refusal that is sent
		ok := r.begin(chat, now)
		if ok {
			r.end(chat, now, true)
		}
		return ok
	}
	if !due(1, now) || due(1, now.Add(59*time.Minute)) || !due(1, now.Add(time.Hour)) {
		t.Fatal("want one refusal per hour")
	}
	now = now.Add(time.Hour)
	for id := int64(2); id < 3*maxRefusals; id++ {
		due(id, now)
	}
	if len(r.last) != maxRefusals {
		t.Fatalf("remembers %d chats, want at most %d", len(r.last), maxRefusals)
	}
	if !due(1, now.Add(2*time.Hour)) || len(r.last) != 1 {
		t.Fatalf("old entries not dropped: %d left", len(r.last))
	}
	later := now.Add(4 * time.Hour)
	if !r.begin(5, later) || r.begin(5, later) {
		t.Fatal("want no second refusal while the first is being sent")
	}
	r.end(5, later, false)
	if !r.begin(5, later) {
		t.Fatal("a refusal that was not sent counts")
	}
}
