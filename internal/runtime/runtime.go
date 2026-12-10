// Package runtime is the shared startup path for the long-running processes
// and the one-shot migrate and retention commands.
package runtime

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Shubhamsk1/crm-sync-engine/db"
	"github.com/Shubhamsk1/crm-sync-engine/internal/config"
	"github.com/Shubhamsk1/crm-sync-engine/internal/faultinject"
	"github.com/Shubhamsk1/crm-sync-engine/internal/httpserver"
	"github.com/Shubhamsk1/crm-sync-engine/internal/observability"
)

func Run(ctx context.Context, service string) error {
	cfg, err := config.Load(service)
	if err != nil {
		return err
	}
	if err := faultinject.Guard(cfg.Env, cfg.FaultInject); err != nil {
		return err
	}
	observability.InitLogger(cfg)
	switch service {
	case "migrate":
		slog.Info("applying migrations")
		return db.Up(ctx, cfg.DatabaseURL)
	case "retention":
		slog.Info("retention sweep is a later unit; nothing to delete in this process")
		return nil
	default:
		return serve(ctx, cfg)
	}
}

func serve(ctx context.Context, cfg config.Config) error {
	shutdown, err := observability.InitTracing(ctx, cfg)
	if err != nil {
		return err
	}
	defer func() { _ = shutdown(context.Background()) }()

	var ready func(context.Context) error
	if cfg.DatabaseURL != "" {
		pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
		if err != nil {
			return fmt.Errorf("postgres: %w", err)
		}
		defer pool.Close()
		ready = pool.Ping
	}
	metrics := observability.NewMetrics(cfg.Service)
	slog.Info("process starting", "fault_inject", cfg.FaultInject != "")
	return httpserver.Run(ctx, cfg, metrics, httpserver.Options{Ready: ready})
}
