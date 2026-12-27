package tgbot

import (
	"context"
	"net/http"
	"strings"
)

// LogOutCloud takes the bot off api.telegram.org, which has to be done once before a
// local Bot API server is used. It reads only the bot token from the environment, and
// always talks to the cloud, whatever address the bot itself is set to.
//
// It may be called again: a bot that is out already is no error. In the source of the Bot
// API server a second call gets 400 "Logged out", or, once the server has forgotten the
// bot, a new login and a new logout. The documentation allows a new login only after 10
// minutes and does not say what a call before that gets; it may be 429, or 401 as for a
// wrong token.
func LogOutCloud(ctx context.Context, getenv func(string) string) error {
	return logOutCloud(ctx, getenv, newHTTPClient(true))
}

func logOutCloud(ctx context.Context, getenv func(string) string, client *http.Client) error {
	token, err := loadToken(func(key, def string) string {
		if v := strings.TrimSpace(getenv(key)); v != "" {
			return v
		}
		return def
	})
	if err != nil {
		return err
	}
	tg := newTelegram(telegramAPI, token)
	tg.client = client
	err = tg.call(ctx, sendTimeout, "logOut", map[string]any{}, nil)
	if ce := asCallError(err); ce != nil && ce.loggedOut {
		return nil
	}
	return err
}

// IsTemporary reports whether the same call may work later. A call that a signal cut off
// is one of them.
func IsTemporary(err error) bool {
	ce := asCallError(err)
	return ce != nil && (ce.retryable() || ce.kind == kindCanceled)
}
