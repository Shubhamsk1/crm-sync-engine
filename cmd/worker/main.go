package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/Shubhamsk1/crm-sync-engine/internal/runtime"
)

func main() {
	os.Exit(run())
}

func run() int {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := runtime.Run(ctx, "worker"); err != nil {
		slog.Error("worker stopped", "err", err)
		return 1
	}
	return 0
}
