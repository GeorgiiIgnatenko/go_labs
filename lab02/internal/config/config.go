package config

import (
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"os"
	"strconv"
	"time"

	"weather/internal/provider"
)

type Config struct {
	Addr        string
	Budget, TTL time.Duration
	Provider    provider.Config
	Level       slog.Level
}

func env(key, value string) string {
	if v, ok := os.LookupEnv(key); ok {
		return v
	}
	return value
}
func Load() (Config, error) {
	var c Config
	c.Addr = env("HTTP_ADDR", ":8080")
	_, port, err := net.SplitHostPort(c.Addr)
	if err != nil || port == "" {
		return c, fmt.Errorf("invalid HTTP_ADDR")
	}
	c.Provider.BaseURL = env("PROVIDER_URL", "http://localhost:9090")
	u, err := url.Parse(c.Provider.BaseURL)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") || u.RawQuery != "" || u.Fragment != "" {
		return c, fmt.Errorf("invalid PROVIDER_URL")
	}
	for _, v := range []struct {
		key, def string
		dest     *time.Duration
	}{
		{"REQUEST_BUDGET", "2s", &c.Budget}, {"PROVIDER_TIMEOUT", "300ms", &c.Provider.Timeout}, {"CACHE_TTL", "60s", &c.TTL}, {"BREAKER_COOLDOWN", "3s", &c.Provider.Breaker.Cooldown},
	} {
		d, err := time.ParseDuration(env(v.key, v.def))
		if err != nil || d <= 0 {
			return c, fmt.Errorf("invalid %s", v.key)
		}
		*v.dest = d
	}
	if c.Provider.Timeout > c.Budget {
		return c, fmt.Errorf("PROVIDER_TIMEOUT exceeds REQUEST_BUDGET")
	}
	for _, v := range []struct {
		key, def string
		min      int
		dest     *int
	}{
		{"RETRY_MAX", "2", 0, &c.Provider.RetryMax}, {"PROVIDER_CONCURRENCY", "8", 1, &c.Provider.Concurrency}, {"BREAKER_FAILURES", "5", 1, &c.Provider.Breaker.Failures},
	} {
		n, err := strconv.Atoi(env(v.key, v.def))
		if err != nil || n < v.min {
			return c, fmt.Errorf("invalid %s", v.key)
		}
		*v.dest = n
	}
	switch env("LOG_LEVEL", "info") {
	case "debug":
		c.Level = slog.LevelDebug
	case "info":
		c.Level = slog.LevelInfo
	case "warn":
		c.Level = slog.LevelWarn
	case "error":
		c.Level = slog.LevelError
	default:
		return c, fmt.Errorf("invalid LOG_LEVEL")
	}
	return c, nil
}
