package tgbot

import (
	"context"
	"net/http"
	"strings"
)

// LogOutCloud takes the bot off api.telegram.org, which has to be done once before a
// local Bot API server is used. It reads only the bot token from the environment, and
// always talks to the cloud, whatever address the bot itself is set to.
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
	return tg.call(ctx, sendTimeout, "logOut", map[string]any{}, nil)
}
