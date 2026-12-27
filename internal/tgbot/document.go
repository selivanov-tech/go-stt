package tgbot

import (
	"bytes"
	"context"
	"encoding/json"
	"mime/multipart"
	"strconv"
	"strings"
	"unicode/utf16"
)

const (
	// maxMessage is Telegram's limit for one message. It is counted here in UTF-16
	// units, as Telegram counts text offsets; that is never less than the characters.
	maxMessage = 4096

	replyFileName = "Расшифровка.txt" // the same for everyone: a name must say nothing
	// textMark tells a phone or an editor that the file is UTF-8, or it may guess wrong.
	textMark = "\ufeff"
	// buttonData is all a button carries. The text is read back from the file.
	buttonData = "text"
)

// fitsOneMessage counts like Telegram, which also trims a message.
func fitsOneMessage(text string) bool {
	units := 0
	for _, r := range strings.TrimSpace(text) {
		units += utf16.RuneLen(r)
	}
	return units <= maxMessage
}

// sendText sends the text of a recording as a file, with note as its caption. A text
// that fits into one message gets a button for that.
func (t *telegram) sendText(ctx context.Context, chat, replyTo int64, text, note string) error {
	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	field := func(name string, value any) {
		s, ok := value.(string)
		if !ok {
			data, _ := json.Marshal(value) // maps of plain values always marshal
			s = string(data)
		}
		_ = form.WriteField(name, s) // a write to a buffer does not fail
	}
	field("chat_id", strconv.FormatInt(chat, 10))
	field("reply_parameters", map[string]any{"message_id": replyTo, "allow_sending_without_reply": true})
	field("disable_content_type_detection", "true")
	if note != "" {
		field("caption", note)
	}
	if fitsOneMessage(text) {
		field("reply_markup", map[string]any{"inline_keyboard": [][]any{{
			map[string]any{"text": textButton, "callback_data": buttonData},
		}}})
	}
	file, _ := form.CreateFormFile("document", replyFileName)
	_, _ = file.Write([]byte(textMark + text))
	_ = form.Close()
	return unsureAnswer(t.post(ctx, t.sendTimeout, "sendDocument", form.FormDataContentType(), body.Bytes(), nil))
}
