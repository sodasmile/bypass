package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"kafka-avro-filter/internal/config"
	"kafka-avro-filter/internal/metrics"
	"kafka-avro-filter/internal/pipeline"
	"kafka-avro-filter/internal/server"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		slog.Error("configuration error", "error", err)
		os.Exit(1)
	}

	// Structured JSON logging is the most scrape-friendly format in Kubernetes.
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: cfg.LogLevel,
	}))
	slog.SetDefault(logger)

	met := metrics.New()

	pipe, err := pipeline.New(cfg, met)
	if err != nil {
		slog.Error("failed to initialise pipeline", "error", err)
		os.Exit(1)
	}

	srv := server.New(cfg.HTTPPort, pipe, met)

	// Capture SIGTERM (Kubernetes pod eviction) and SIGINT (Ctrl-C).
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	// HTTP server runs in the background; pipeline owns the main goroutine.
	srvErr := make(chan error, 1)
	go func() {
		if err := srv.ListenAndServe(); err != nil {
			srvErr <- err
		}
	}()

	// Run the pipeline; returns when ctx is cancelled or a fatal error occurs.
	pipeErr := make(chan error, 1)
	go func() {
		pipeErr <- pipe.Run(ctx)
	}()

	select {
	case err := <-pipeErr:
		if err != nil {
			slog.Error("pipeline terminated with error", "error", err)
		}
	case err := <-srvErr:
		slog.Error("HTTP server terminated", "error", err)
		stop() // trigger pipeline shutdown
	case <-ctx.Done():
		slog.Info("shutdown signal received")
	}

	// Graceful HTTP shutdown (max 5 s).
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutCtx); err != nil {
		slog.Warn("HTTP server shutdown error", "error", err)
	}

	// Wait for pipeline goroutine to finish if we haven't already.
	select {
	case err := <-pipeErr:
		if err != nil {
			slog.Error("pipeline shutdown error", "error", err)
			os.Exit(1)
		}
	case <-time.After(10 * time.Second):
		slog.Warn("pipeline did not stop within 10s, exiting anyway")
		os.Exit(1)
	}

	slog.Info("shutdown complete")
}
