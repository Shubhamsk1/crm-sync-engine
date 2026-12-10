// Package db applies the goose migrations embedded from db/migrations.
package db

import (
	"context"
	"database/sql"
	"embed"
	"fmt"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
)

//go:embed migrations/*.sql
var migrations embed.FS

func Up(ctx context.Context, databaseURL string) error {
	return run(ctx, databaseURL, goose.UpContext)
}

func Down(ctx context.Context, databaseURL string) error {
	return run(ctx, databaseURL, goose.DownContext)
}

func run(ctx context.Context, databaseURL string, fn func(context.Context, *sql.DB, string, ...goose.OptionsFunc) error) error {
	sqlDB, err := sql.Open("pgx", databaseURL)
	if err != nil {
		return fmt.Errorf("open db: %w", err)
	}
	defer func() { _ = sqlDB.Close() }()
	if err := sqlDB.PingContext(ctx); err != nil {
		return fmt.Errorf("ping db: %w", err)
	}
	goose.SetBaseFS(migrations)
	if err := goose.SetDialect("postgres"); err != nil {
		return err
	}
	if err := fn(ctx, sqlDB, "migrations"); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	return nil
}
