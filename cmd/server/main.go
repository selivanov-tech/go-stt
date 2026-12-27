package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/selivanov-tech/go-stt/internal/api"
	"github.com/selivanov-tech/go-stt/internal/buildinfo"
	"github.com/selivanov-tech/go-stt/internal/config"
	"github.com/selivanov-tech/go-stt/internal/queue"
	"github.com/selivanov-tech/go-stt/internal/store"
	"github.com/selivanov-tech/go-stt/internal/worker"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		if err := healthcheck(config.Load().Addr); err != nil {
			fmt.Fprintln(os.Stderr, "unhealthy:", err)
			os.Exit(1)
		}
		return
	}

	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, nil)))

	cfg := config.Load()
	if err := cfg.Validate(); err != nil {
		slog.Error("invalid config", "err", err)
		os.Exit(1)
	}

	st, err := openStore(cfg)
	if err != nil {
		slog.Error("store init failed", "err", err)
		os.Exit(1)
	}

	var sup *worker.Supervisor
	if cfg.WorkerAutostart {
		sup = worker.New(cfg.WorkerCmd, cfg.WorkerDir)
		if err := sup.Start(); err != nil {
			slog.Error("worker start failed", "err", err)
			os.Exit(1)
		}
		if err := worker.WaitHealthy(cfg.WorkerURL, 60*time.Second); err != nil {
			slog.Warn("worker not healthy", "err", err)
		}
	}

	// Before the first job starts: a port that is taken must not cost the jobs an attempt.
	listener, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		slog.Error("listen failed", "err", err)
		os.Exit(1)
	}
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)

	// Every admitted job gets a goroutine; the limit on transcriptions is in the API.
	q := queue.NewInProc(cfg.MaxInFlight(), cfg.MaxInFlight())
	srv := api.NewServer(cfg, q, st.Jobs, api.WithAudio(st.Audio))
	if cfg.Durable() {
		if err := srv.Recover(context.Background()); err != nil {
			slog.Error("job recovery failed", "err", err)
			os.Exit(1)
		}
	}

	httpServer := &http.Server{Handler: srv.Routes(), ReadHeaderTimeout: 10 * time.Second}

	go func() {
		slog.Info("go-stt listening",
			"addr", cfg.Addr,
			"profile", cfg.Profile,
			"default_engine", cfg.DefaultEngine,
			"worker", cfg.WorkerURL,
			"commit", buildinfo.Commit,
			"running_limit", cfg.QueueWorkers,
			"waiting_limit", cfg.QueueBuffer,
			"correction", cfg.CorrectAPIKey != "",
			"consumers", cfg.Tokens.Len(),
			"durable_jobs", cfg.Durable(),
			"windows", cfg.WorkerAudioDir != "",
			"max_upload_mb", cfg.MaxUploadMB,
		)
		if err := httpServer.Serve(listener); err != nil && err != http.ErrServerClosed {
			slog.Error("listen failed", "err", err)
			os.Exit(1)
		}
	}()

	<-stop
	slog.Info("shutting down", "limit", cfg.DrainTimeout)

	ctx, cancel := context.WithTimeout(context.Background(), cfg.DrainTimeout)
	defer cancel()
	srv.Drain(ctx) // the port stays open for polls and refusals until the work is done
	if httpServer.Shutdown(ctx) != nil {
		_ = httpServer.Close()
	}
	_ = st.Close()
	if sup != nil {
		sup.Stop()
	}
	slog.Info("stopped")
}

func openStore(cfg config.Config) (*store.Backend, error) {
	if cfg.Durable() {
		return store.OpenDir(cfg.DataDir, store.WithWorkerPath(cfg.WorkerAudioDir))
	}
	return store.Build(cfg.Store)
}
