package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestProdRefusesFaultInjection(t *testing.T) {
	t.Setenv("CRM_SYNC_ENV", "prod")
	t.Setenv("CRM_SYNC_DATABASE_URL", "postgres://example")
	t.Setenv("CRM_SYNC_FAULT_INJECT", "kill")
	t.Setenv("CRM_SYNC_CONFIG", filepath.Join(t.TempDir(), "missing-not-used.yaml"))
	// CRM_SYNC_CONFIG pointing at a missing file must fail before the prod check
	// only when the file is required. Point it at an empty file instead.
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte("env: prod\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CRM_SYNC_CONFIG", path)
	if _, err := Load("api"); err == nil {
		t.Fatal("expected fault injection to be refused")
	}
}

func TestLocalDefaultsDatabase(t *testing.T) {
	t.Setenv("CRM_SYNC_ENV", "local")
	t.Setenv("CRM_SYNC_CONFIG", filepath.Join(t.TempDir(), "none.yaml"))
	dir := t.TempDir()
	path := filepath.Join(dir, "c.yaml")
	if err := os.WriteFile(path, []byte("env: local\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CRM_SYNC_CONFIG", path)
	cfg, err := Load("worker")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.DatabaseURL == "" || cfg.HTTPAddr != ":8082" {
		t.Fatalf("cfg: %+v", cfg)
	}
}

func TestUnsetEnvExits(t *testing.T) {
	t.Setenv("CRM_SYNC_ENV", "")
	dir := t.TempDir()
	path := filepath.Join(dir, "c.yaml")
	if err := os.WriteFile(path, []byte("{}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CRM_SYNC_CONFIG", path)
	if _, err := Load("api"); err == nil {
		t.Fatal("expected missing env to fail")
	}
}
