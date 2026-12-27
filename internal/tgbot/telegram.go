package tgbot

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strings"
	"sync/atomic"
	"time"
)

const (
	telegramAPI = "https://api.telegram.org"

	// maxFileBytes is what the Bot API lets a bot download.
	maxFileBytes = 20 << 20

	maxAPIResponse  = 16 << 20
	callTimeout     = 10 * time.Second
	downloadTimeout = 3 * time.Minute
)

type telegram struct {
	base   string
	token  Secret
	client *http.Client

	sendTimeout time.Duration // for one sendMessage; tests shorten it
}

func newTelegram(base string, token Secret) *telegram {
	return &telegram{base: base, token: token, client: newHTTPClient(true), sendTimeout: callTimeout}
}

type update struct {
	ID      int64    `json:"update_id"`
	Message *message `json:"message"`
}

type message struct {
	ID   int64 `json:"message_id"`
	Chat struct {
		ID   int64  `json:"id"`
		Type string `json:"type"`
	} `json:"chat"`
	Voice     *media `json:"voice"`
	Audio     *media `json:"audio"`
	VideoNote *media `json:"video_note"`
	Document  *media `json:"document"`
}

type media struct {
	FileID   string `json:"file_id"`
	MimeType string `json:"mime_type"`
	Size     int64  `json:"file_size"` // 0 when Telegram did not say
	Duration int64  `json:"duration"`  // seconds; documents have none
}

// recording returns the audio of the message and what kind of message it is.
func (m *message) recording() (*media, string) {
	switch {
	case m.Voice != nil:
		return m.Voice, "voice"
	case m.Audio != nil:
		return m.Audio, "audio"
	case m.VideoNote != nil:
		return m.VideoNote, "video_note"
	case m.Document != nil && isAudioType(m.Document.MimeType):
		return m.Document, "document"
	default:
		return nil, ""
	}
}

func isAudioType(mime string) bool {
	mime = strings.ToLower(mime)
	return strings.HasPrefix(mime, "audio/") || mime == "application/ogg"
}

// call runs one Bot API method and decodes its result into out (nil to ignore it).
func (t *telegram) call(ctx context.Context, timeout time.Duration, method string, params, out any) error {
	op := "telegram " + method
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	body, err := json.Marshal(params)
	if err != nil {
		return &callError{op: op, kind: kindDecode}
	}
	endpoint := t.base + "/bot" + t.token.reveal() + "/" + method
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return transportError(op, err)
	}
	req.Header.Set("Content-Type", "application/json")
	// The error alone does not tell a connection that was never made from an answer that
	// never came: both can be the same timeout.
	var connected atomic.Bool
	req = req.WithContext(httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GotConn: func(httptrace.GotConnInfo) { connected.Store(true) },
	}))
	resp, err := t.client.Do(req)
	if err != nil {
		ce := transportError(op, err)
		ce.connected = connected.Load()
		return ce
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxAPIResponse))
	if err != nil {
		ce := transportError(op, err)
		ce.connected = true
		return ce
	}

	var envelope struct {
		OK          bool            `json:"ok"`
		Result      json.RawMessage `json:"result"`
		Description string          `json:"description"`
		Parameters  struct {
			RetryAfter int `json:"retry_after"`
		} `json:"parameters"`
	}
	decodeErr := json.Unmarshal(data, &envelope)
	if resp.StatusCode != http.StatusOK {
		return &callError{
			op:         op,
			kind:       kindHTTP,
			code:       resp.StatusCode,
			retryAfter: time.Duration(envelope.Parameters.RetryAfter) * time.Second,
			tooBig:     strings.Contains(envelope.Description, "file is too big"),
		}
	}
	if decodeErr != nil || !envelope.OK {
		return &callError{op: op, kind: kindDecode, connected: true}
	}
	if out != nil && json.Unmarshal(envelope.Result, out) != nil {
		return &callError{op: op, kind: kindDecode, connected: true}
	}
	return nil
}

// getUpdates long-polls for messages. Each update is decoded on its own, so one
// with an unexpected shape cannot block the ones after it.
func (t *telegram) getUpdates(ctx context.Context, offset int64, wait time.Duration, limit int) ([]update, error) {
	params := map[string]any{
		"offset":          offset,
		"limit":           limit,
		"timeout":         int(wait.Seconds()),
		"allowed_updates": []string{"message"},
	}
	var raw []json.RawMessage
	if err := t.call(ctx, wait+callTimeout, "getUpdates", params, &raw); err != nil {
		return nil, err
	}
	updates := make([]update, 0, len(raw))
	for _, r := range raw {
		var u update
		if json.Unmarshal(r, &u) != nil {
			var bare struct {
				ID int64 `json:"update_id"`
			}
			if json.Unmarshal(r, &bare) != nil {
				continue
			}
			u = update{ID: bare.ID}
		}
		updates = append(updates, u)
	}
	return updates, nil
}

// sendMessage sends plain text (no parse_mode, so nothing in a transcript is read
// as markup). replyTo 0 sends it on its own.
func (t *telegram) sendMessage(ctx context.Context, chat int64, text string, replyTo int64, silent bool) (int64, error) {
	params := map[string]any{
		"chat_id":              chat,
		"text":                 text,
		"link_preview_options": map[string]any{"is_disabled": true},
	}
	if replyTo != 0 {
		params["reply_parameters"] = map[string]any{"message_id": replyTo, "allow_sending_without_reply": true}
	}
	if silent {
		params["disable_notification"] = true
	}
	var sent struct {
		ID int64 `json:"message_id"`
	}
	err := t.call(ctx, t.sendTimeout, "sendMessage", params, &sent)
	if ce := asCallError(err); ce != nil {
		// An HTTP error is an answer: Telegram did not take the message.
		ce.unsure = ce.connected && ce.kind != kindHTTP
	}
	return sent.ID, err
}

func (t *telegram) editMessage(ctx context.Context, chat, id int64, text string) error {
	return t.call(ctx, callTimeout, "editMessageText", map[string]any{"chat_id": chat, "message_id": id, "text": text}, nil)
}

func (t *telegram) sendTyping(ctx context.Context, chat int64) error {
	return t.call(ctx, callTimeout, "sendChatAction", map[string]any{"chat_id": chat, "action": "typing"}, nil)
}

func (t *telegram) deleteMessage(ctx context.Context, chat, id int64) error {
	return t.call(ctx, callTimeout, "deleteMessage", map[string]any{"chat_id": chat, "message_id": id}, nil)
}

type remoteFile struct {
	Path string `json:"file_path"`
	Size int64  `json:"file_size"`
}

func (t *telegram) getFile(ctx context.Context, fileID string) (remoteFile, error) {
	var f remoteFile
	err := t.call(ctx, callTimeout, "getFile", map[string]any{"file_id": fileID}, &f)
	return f, err
}

// download reads a file into memory and stops once it is longer than limit.
func (t *telegram) download(ctx context.Context, path string, limit int64) ([]byte, error) {
	const op = "telegram download"
	ctx, cancel := context.WithTimeout(ctx, downloadTimeout)
	defer cancel()

	endpoint := t.base + "/file/bot" + t.token.reveal() + "/" + (&url.URL{Path: path}).EscapedPath()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, transportError(op, err)
	}
	resp, err := t.client.Do(req)
	if err != nil {
		return nil, transportError(op, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, &callError{op: op, kind: kindHTTP, code: resp.StatusCode}
	}

	var buf bytes.Buffer
	if n := resp.ContentLength; n > 0 && n <= limit {
		buf.Grow(int(n) + bytes.MinRead)
	}
	if _, err := buf.ReadFrom(io.LimitReader(resp.Body, limit+1)); err != nil {
		return nil, transportError(op, err)
	}
	if int64(buf.Len()) > limit {
		return nil, &callError{op: op, kind: kindHTTP, code: http.StatusRequestEntityTooLarge, tooBig: true}
	}
	return buf.Bytes(), nil
}
