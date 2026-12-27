package tgbot

import (
	"fmt"
	"time"
)

// What the user sees. The bot speaks Russian.
const (
	textStatus      = "🎧 Распознаю…"
	textQueued      = "⏳ Запись получена и ждёт в очереди. Пришлю текст, как только он будет готов."
	textRefusal     = "Этот бот работает только для своих. Ваш номер чата: %d. Передайте его владельцу бота, чтобы получить доступ."
	textHelp        = "Пришлите голосовое сообщение, аудиофайл или видео, и я отвечу текстом."
	textTooBig      = "Файл слишком большой: я могу принять до %d МБ. Пришлите запись покороче или частями."
	textTooLong     = "Запись слишком длинная: я принимаю до %s. Пришлите запись покороче или частями."
	textUncorrected = "⚠️ Текст без правки: возможны ошибки в словах и знаках препинания."
	textPartly      = "⚠️ Часть текста без правки: там возможны ошибки в словах и знаках препинания."
	textButton      = "Отправить сообщением"
	textNoSpeech    = "Не нашёл речи в этой записи."
	textBusy        = "Сейчас много записей в очереди. Попробуйте ещё раз через минуту."
	textChatFull    = "Эту запись я не взял: у вас уже слишком много записей в очереди. Дождитесь ответов и пришлите её ещё раз."
	textFailed      = "Не получилось распознать запись. Попробуйте отправить её ещё раз."
	textTimeout     = "Распознавание заняло слишком много времени. Попробуйте прислать запись покороче."
)

func tooBigText(limit int64) string { return fmt.Sprintf(textTooBig, limit>>20) }

func tooLongText(limit time.Duration) string {
	n, one, many := int(limit/time.Second), "секунды", "секунд"
	if n%60 == 0 {
		n, one, many = n/60, "минуты", "минут"
	}
	word := many
	if n%10 == 1 && n%100 != 11 {
		word = one
	}
	return fmt.Sprintf(textTooLong, fmt.Sprintf("%d %s", n, word))
}
