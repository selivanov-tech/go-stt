// Command tg-bot answers Telegram voice notes with their text, using go-stt.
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
	os.Exit(run(ctx, os.Getenv, os.Stderr))
}

func run(ctx context.Context, getenv func(string) string, stderr io.Writer) int {
	logger := slog.New(slog.NewTextHandler(stderr, nil))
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
