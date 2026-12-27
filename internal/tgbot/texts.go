package tgbot

import (
	"fmt"
	"strings"
	"time"
)

// What the user sees. The bot speaks Russian.
const (
	textStatus      = "🎧 Распознаю…"
	textProgress    = textStatus + " Готово %s из %s."
	textCorrecting  = "🎧 Распознал, исправляю ошибки…"
	textQueued      = "⏳ Запись получена и ждёт в очереди. Пришлю текст, как только он будет готов."
	textRefusal     = "Этот бот работает только для своих. Ваш номер чата: %d. Передайте его владельцу бота, чтобы получить доступ."
	textHelp        = "Пришлите голосовое сообщение, аудиофайл или видео, и я отвечу текстом."
	textTooBig      = "Файл слишком большой: я могу принять до %d МБ. Пришлите запись покороче или частями."
	textTooLong     = "Запись слишком длинная: я принимаю до %s. Пришлите её частями."
	textTooLongOpen = "Запись слишком длинная. Пришлите её частями."
	textUncorrected = "⚠️ Текст без правки: возможны ошибки в словах и знаках препинания."
	textPartly      = "⚠️ Часть текста без правки: там возможны ошибки в словах и знаках препинания."
	textButton      = "Отправить сообщением"
	textOldFile     = "Не могу прочитать этот файл: сообщение слишком старое. Откройте файл сами."
	textUnreadFile  = "Не получилось прочитать файл. Откройте его сами или нажмите кнопку ещё раз."
	textNoSpeech    = "Не нашёл речи в этой записи."
	textBusy        = "Сейчас много записей в очереди. Попробуйте ещё раз через минуту."
	textChatFull    = "Эту запись я не взял: у вас уже слишком много записей в очереди. Дождитесь ответов и пришлите её ещё раз."
	textNoSound     = "Не смог прочитать звук в этом файле. Проверьте, что он открывается, и пришлите его ещё раз."
	textFailed      = "Не получилось распознать запись. Попробуйте отправить её ещё раз."
	textTimeout     = "Распознавание заняло слишком много времени. Попробуйте прислать запись покороче."
)

func tooBigText(limit int64) string { return fmt.Sprintf(textTooBig, limit>>20) }

// tooLongText names the limit in the genitive: "до 2 часов 30 минут".
func tooLongText(limit time.Duration) string {
	if limit <= 0 {
		return textTooLongOpen
	}
	word := func(n int, one, many string) string {
		if n%10 == 1 && n%100 != 11 {
			return fmt.Sprintf("%d %s", n, one)
		}
		return fmt.Sprintf("%d %s", n, many)
	}
	seconds := int(limit / time.Second)
	if seconds%60 != 0 {
		return fmt.Sprintf(textTooLong, word(seconds, "секунды", "секунд"))
	}
	var parts []string
	if h := seconds / 3600; h > 0 {
		parts = append(parts, word(h, "часа", "часов"))
	}
	if m := seconds / 60 % 60; m > 0 || len(parts) == 0 {
		parts = append(parts, word(m, "минуты", "минут"))
	}
	return fmt.Sprintf(textTooLong, strings.Join(parts, " "))
}

// longRecording is where progress is worth showing.
const longRecording = 3 * 60 // seconds

// progressText is what the status message says.
func progressText(p *progress) string {
	switch {
	case p == nil || p.TotalS <= longRecording:
		return textStatus
	case p.DoneS >= p.TotalS:
		return textCorrecting
	}
	minutes := func(seconds float64) string {
		m := int(max(seconds, 0)) / 60
		if m < 60 {
			return fmt.Sprintf("%d мин", m)
		}
		return fmt.Sprintf("%d ч %d мин", m/60, m%60)
	}
	return fmt.Sprintf(textProgress, minutes(p.DoneS), minutes(p.TotalS))
}
