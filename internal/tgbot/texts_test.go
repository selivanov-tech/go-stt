package tgbot

import (
	"strings"
	"testing"
	"time"
)

func TestTooLongText(t *testing.T) {
	for limit, want := range map[time.Duration]string{
		time.Minute:                "до 1 минуты.",
		10 * time.Minute:           "до 10 минут.",
		11 * time.Minute:           "до 11 минут.",
		21 * time.Minute:           "до 21 минуты.",
		90 * time.Second:           "до 90 секунд.",
		121 * time.Second:          "до 121 секунды.",
		0:                          "Запись слишком длинная. Пришлите",
		time.Hour:                  "до 1 часа.",
		9000 * time.Second:         "до 2 часов 30 минут.",
		21*time.Hour + time.Minute: "до 21 часа 1 минуты.",
	} {
		if got := tooLongText(limit); !strings.Contains(got, want) {
			t.Errorf("%v: %q does not contain %q", limit, got, want)
		}
	}
}

func TestProgressText(t *testing.T) {
	for want, p := range map[string]*progress{
		"🎧 Распознаю…":                                 nil,
		"🎧 Распознаю… Готово 0 мин из 3 мин.":          {59, 181},
		"🎧 Распознаю… Готово 1 ч 0 мин из 2 ч 30 мин.": {3600, 9000},
		"🎧 Распознал, исправляю ошибки…":               {9000, 9000},
	} {
		if got := progressText(p); got != want {
			t.Errorf("%+v: %q, want %q", p, got, want)
		}
	}
	if got := progressText(&progress{60, 180}); got != textStatus {
		t.Errorf("a short recording shows %q", got)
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
