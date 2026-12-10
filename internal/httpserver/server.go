// Package httpserver serves /healthz, /readyz, and /metrics, and shuts down
// when the context is cancelled.
package httpserver

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/Shubhamsk1/crm-sync-engine/internal/config"
	"github.com/Shubhamsk1/crm-sync-engine/internal/observability"
)

type Options struct {
	Ready    func(context.Context) error
	OnListen func(httpBase, metricsBase string)
}

func Run(ctx context.Context, cfg config.Config, metrics *observability.Metrics, opts Options) error {
	httpLn, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("http listen: %w", err)
	}
	metricsLn, err := net.Listen("tcp", cfg.MetricsAddr)
	if err != nil {
		_ = httpLn.Close()
		return fmt.Errorf("metrics listen: %w", err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if opts.Ready != nil {
			if err := opts.Ready(r.Context()); err != nil {
				http.Error(w, "not ready", http.StatusServiceUnavailable)
				return
			}
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	httpSrv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	metricsSrv := &http.Server{
		Handler:           metrics.Handler,
		ReadHeaderTimeout: 5 * time.Second,
	}

	errCh := make(chan error, 2)
	go func() { errCh <- httpSrv.Serve(httpLn) }()
	go func() { errCh <- metricsSrv.Serve(metricsLn) }()

	if opts.OnListen != nil {
		opts.OnListen("http://"+httpLn.Addr().String(), "http://"+metricsLn.Addr().String())
	}
	slog.Info("listening", "http", httpLn.Addr().String(), "metrics", metricsLn.Addr().String())

	select {
	case <-ctx.Done():
	case err := <-errCh:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutdownCtx)
	_ = metricsSrv.Shutdown(shutdownCtx)
	return nil
}
