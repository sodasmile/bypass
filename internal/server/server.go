// Package server exposes three HTTP endpoints:
//
//   - GET /healthz  – liveness probe (always 200 while the process is alive)
//   - GET /readyz   – readiness probe (200 once the pipeline loop is running)
//   - GET /metrics  – Prometheus/OpenMetrics scrape endpoint
package server

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"kafka-avro-filter/internal/metrics"
	"kafka-avro-filter/internal/pipeline"
)

// Server wraps a net/http.Server with the three endpoints pre-wired.
type Server struct {
	inner *http.Server
}

// New creates a Server listening on the given port.
func New(port int, pipe *pipeline.Pipeline, met *metrics.Metrics) *Server {
	mux := http.NewServeMux()

	// Liveness: the process is alive ↔ the handler runs.
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, "ok")
	})

	// Readiness: the pipeline consumer loop must be active.
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		if pipe.IsReady() {
			w.WriteHeader(http.StatusOK)
			fmt.Fprint(w, "ready")
		} else {
			w.WriteHeader(http.StatusServiceUnavailable)
			fmt.Fprint(w, "not ready")
		}
	})

	// Prometheus/OpenMetrics scraping.
	mux.Handle("/metrics", promhttp.HandlerFor(
		met.Registry,
		promhttp.HandlerOpts{
			EnableOpenMetrics: true, // supports both Prometheus text and OpenMetrics
		},
	))

	return &Server{
		inner: &http.Server{
			Addr:         fmt.Sprintf(":%d", port),
			Handler:      mux,
			ReadTimeout:  5 * time.Second,
			WriteTimeout: 10 * time.Second,
			IdleTimeout:  120 * time.Second,
		},
	}
}

// ListenAndServe starts serving.  It returns a non-nil error when the server
// stops (including http.ErrServerClosed on graceful shutdown).
func (s *Server) ListenAndServe() error {
	ln, err := net.Listen("tcp", s.inner.Addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", s.inner.Addr, err)
	}
	slog.Info("HTTP server listening", "addr", s.inner.Addr)
	return s.inner.Serve(ln)
}

// Shutdown gracefully drains active connections.
func (s *Server) Shutdown(ctx context.Context) error {
	return s.inner.Shutdown(ctx)
}
