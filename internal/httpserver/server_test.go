package httpserver

import (
	"context"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/Shubhamsk1/crm-sync-engine/internal/config"
	"github.com/Shubhamsk1/crm-sync-engine/internal/observability"
)

func TestHealthAndShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	metrics := observability.NewMetrics("test")
	got := make(chan [2]string, 1)
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, config.Config{HTTPAddr: "127.0.0.1:0", MetricsAddr: "127.0.0.1:0", Service: "test"}, metrics, Options{
			Ready: func(context.Context) error { return nil },
			OnListen: func(httpBase, metricsBase string) {
				got <- [2]string{httpBase, metricsBase}
			},
		})
	}()
	var bases [2]string
	select {
	case bases = <-got:
	case <-time.After(5 * time.Second):
		t.Fatal("server did not listen")
	}
	for _, path := range []string{"/healthz", "/readyz"} {
		resp, err := http.Get(bases[0] + path)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != 200 {
			t.Fatalf("%s: %d %s", path, resp.StatusCode, body)
		}
	}
	resp, err := http.Get(bases[1] + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != 200 || len(body) == 0 {
		t.Fatalf("metrics: %d %d bytes", resp.StatusCode, len(body))
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("shutdown timed out")
	}
}
