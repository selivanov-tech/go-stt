// Command tg-bot answers Telegram voice notes with their text, using go-stt.
//
// "tg-bot logout-cloud" takes the bot off api.telegram.org, once, before a local Bot
// API server is used. It ends with 0 only when Telegram has confirmed it.
package main

import (
	"context"
	"io"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/selivanov-tech/go-stt/internal/tgbot"
)

func main() {
	// net/http writes a few warnings of its own to the standard logger, and they may
	// quote what a server sent. The bot logs through slog only.
	log.SetOutput(io.Discard)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	context.AfterFunc(ctx, stop) // a second signal ends the process at once
	os.Exit(run(ctx, os.Args[1:], os.Getenv, os.Stderr, tgbot.LogOutCloud))
}

func run(ctx context.Context, args []string, getenv func(string) string, stderr io.Writer,
	logOutCloud func(context.Context, func(string) string) error) int {
	logger := slog.New(slog.NewTextHandler(stderr, nil))
	switch {
	case len(args) == 0:
	case len(args) == 1 && args[0] == "logout-cloud":
		if err := logOutCloud(ctx, getenv); err != nil {
			logger.Error("not logged out of api.telegram.org", "err", err)
			return 1
		}
		logger.Info("logged out of api.telegram.org")
		return 0
	default:
		logger.Error("unknown arguments: use tg-bot or tg-bot logout-cloud")
		return 2
	}

	cfg, err := tgbot.LoadConfig(getenv)
	if err != nil {
		logger.Error("invalid config", "err", err)
		return 1
	}
	if err := tgbot.New(cfg, logger).Run(ctx); err != nil {
		logger.Error("bot failed", "err", err)
		return 1
	}
	return 0
}
