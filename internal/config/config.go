// Package config loads process settings from a YAML file and the environment.
// Environment variables win. CRM_SYNC_ENV must be local or prod.
package config

import (
	"errors"
	"fmt"
	"os"
	"strings"

	"gopkg.in/yaml.v3"
)

const (
	EnvLocal = "local"
	EnvProd  = "prod"
)

type Config struct {
	Env          string `yaml:"env"`
	Service      string `yaml:"service"`
	HTTPAddr     string `yaml:"http_addr"`
	MetricsAddr  string `yaml:"metrics_addr"`
	DatabaseURL  string `yaml:"database_url"`
	RedisAddr    string `yaml:"redis_addr"`
	LogLevel     string `yaml:"log_level"`
	OTELEndpoint string `yaml:"otel_endpoint"`
	KMSKeyID     string `yaml:"kms_key_id"`
	KMSMode      string `yaml:"kms_mode"`
	FaultInject  string `yaml:"fault_inject"`
	MCPToken     string `yaml:"mcp_token"`
}

func Load(service string) (Config, error) {
	cfg := defaults(service)
	if _, err := os.Stat("config.yaml"); err == nil {
		if err := readFile("config.yaml", &cfg); err != nil {
			return Config{}, err
		}
	}
	if path, ok := os.LookupEnv("CRM_SYNC_CONFIG"); ok {
		if err := readFile(path, &cfg); err != nil {
			return Config{}, err
		}
	}
	applyEnv(&cfg)
	if cfg.Service == "" {
		cfg.Service = service
	}
	if cfg.Env == EnvLocal {
		if cfg.DatabaseURL == "" {
			cfg.DatabaseURL = "postgres://crm:crm@127.0.0.1:5432/crm?sslmode=disable"
		}
		if cfg.RedisAddr == "" {
			cfg.RedisAddr = "127.0.0.1:6379"
		}
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func (c Config) Validate() error {
	switch c.Env {
	case EnvLocal, EnvProd:
	default:
		return errors.New("CRM_SYNC_ENV must be local or prod")
	}
	if c.Env == EnvProd && c.FaultInject != "" {
		return errors.New("CRM_SYNC_FAULT_INJECT is refused when CRM_SYNC_ENV=prod")
	}
	if c.Env == EnvProd && c.KMSMode == "local" {
		return errors.New("CRM_SYNC_KMS_MODE=local is refused when CRM_SYNC_ENV=prod")
	}
	if c.Env == EnvProd && c.DatabaseURL == "" {
		return errors.New("database_url is required when CRM_SYNC_ENV=prod")
	}
	if c.Service == "migrate" && c.DatabaseURL == "" {
		return errors.New("database_url is required to migrate")
	}
	return nil
}

func defaults(service string) Config {
	httpAddr, metricsAddr := ":8080", ":9090"
	switch service {
	case "webhook-ingress":
		httpAddr, metricsAddr = ":8081", ":9091"
	case "worker":
		httpAddr, metricsAddr = ":8082", ":9092"
	case "mcp":
		httpAddr, metricsAddr = ":8083", ":9093"
	}
	return Config{
		Service:     service,
		HTTPAddr:    httpAddr,
		MetricsAddr: metricsAddr,
		LogLevel:    "info",
	}
}

func readFile(path string, cfg *Config) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("config file: %w", err)
	}
	if err := yaml.Unmarshal(b, cfg); err != nil {
		return fmt.Errorf("config file: %w", err)
	}
	return nil
}

func applyEnv(cfg *Config) {
	set := func(key string, dest *string) {
		if v, ok := os.LookupEnv(key); ok {
			*dest = v
		}
	}
	set("CRM_SYNC_ENV", &cfg.Env)
	set("CRM_SYNC_HTTP_ADDR", &cfg.HTTPAddr)
	set("CRM_SYNC_METRICS_ADDR", &cfg.MetricsAddr)
	set("CRM_SYNC_DATABASE_URL", &cfg.DatabaseURL)
	set("CRM_SYNC_REDIS_ADDR", &cfg.RedisAddr)
	set("CRM_SYNC_LOG_LEVEL", &cfg.LogLevel)
	set("CRM_SYNC_OTEL_ENDPOINT", &cfg.OTELEndpoint)
	set("CRM_SYNC_KMS_KEY_ID", &cfg.KMSKeyID)
	set("CRM_SYNC_KMS_MODE", &cfg.KMSMode)
	set("CRM_SYNC_FAULT_INJECT", &cfg.FaultInject)
	set("CRM_SYNC_MCP_TOKEN", &cfg.MCPToken)
	cfg.Env = strings.TrimSpace(cfg.Env)
}
