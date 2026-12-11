// Package config читает конфигурацию сервисов из переменных окружения.
package config

import (
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"strings"
	"time"
)

// Config — конфигурация одного сервиса цепочки.
type Config struct {
	HTTPAddr string
	// UpstreamURL — адрес следующего сервиса цепочки; у склада пусто.
	UpstreamURL string
	// ChaosURL — адрес контроллера возмущений; пусто — возмущений нет.
	ChaosURL        string
	LogLevel        slog.Level
	ShutdownTimeout time.Duration
}

// Load читает конфигурацию. upstreamVar — имя переменной с адресом следующего
// сервиса цепочки, пустое у склада.
func Load(defaultAddr, upstreamVar string) (Config, error) {
	cfg := Config{
		HTTPAddr:        env("HTTP_ADDR", defaultAddr),
		ChaosURL:        env("CHAOS_URL", ""),
		LogLevel:        slog.LevelInfo,
		ShutdownTimeout: 5 * time.Second,
	}
	if upstreamVar != "" {
		cfg.UpstreamURL = strings.TrimRight(env(upstreamVar, ""), "/")
		if err := absolute(upstreamVar, cfg.UpstreamURL); err != nil {
			return Config{}, err
		}
	}
	if cfg.ChaosURL != "" {
		if err := absolute("CHAOS_URL", cfg.ChaosURL); err != nil {
			return Config{}, err
		}
	}
	if raw := env("SHUTDOWN_TIMEOUT", ""); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d <= 0 {
			return Config{}, fmt.Errorf("SHUTDOWN_TIMEOUT: нужна положительная длительность, получено %q", raw)
		}
		cfg.ShutdownTimeout = d
	}
	switch raw := strings.ToLower(env("LOG_LEVEL", "info")); raw {
	case "debug":
		cfg.LogLevel = slog.LevelDebug
	case "info":
		cfg.LogLevel = slog.LevelInfo
	case "warn":
		cfg.LogLevel = slog.LevelWarn
	case "error":
		cfg.LogLevel = slog.LevelError
	default:
		return Config{}, fmt.Errorf("LOG_LEVEL: неизвестный уровень: %q", raw)
	}
	return cfg, nil
}

func absolute(name, raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return fmt.Errorf("%s: нужен абсолютный адрес, получено %q", name, raw)
	}
	return nil
}

func env(name, def string) string {
	if v, ok := os.LookupEnv(name); ok && v != "" {
		return v
	}
	return def
}
