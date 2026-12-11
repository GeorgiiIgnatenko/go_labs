package config

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	Addr, Database, Topic   string
	Brokers                 []string
	Interval, TTL, Shutdown time.Duration
	Batch                   int
	Level                   slog.Level
}

func env(k, v string) string {
	if value, ok := os.LookupEnv(k); ok {
		return value
	}
	return v
}
func Load() (Config, error) {
	var c Config
	c.Addr = env("HTTP_ADDR", ":8080")
	c.Database = os.Getenv("DATABASE_URL")
	c.Topic = env("KAFKA_TOPIC", "charges")
	if strings.TrimSpace(c.Database) == "" {
		return c, errors.New("missing DATABASE_URL")
	}
	if c.Addr == "" || c.Topic == "" {
		return c, errors.New("empty HTTP_ADDR or KAFKA_TOPIC")
	}
	for _, b := range strings.Split(os.Getenv("KAFKA_BROKERS"), ",") {
		b = strings.TrimSpace(b)
		if b == "" {
			return c, errors.New("missing KAFKA_BROKERS")
		}
		c.Brokers = append(c.Brokers, b)
	}
	for _, v := range []struct {
		key, def string
		dst      *time.Duration
	}{
		{"RELAY_INTERVAL", "200ms", &c.Interval}, {"IDEMPOTENCY_TTL", "24h", &c.TTL}, {"SHUTDOWN_TIMEOUT", "5s", &c.Shutdown},
	} {
		d, err := time.ParseDuration(env(v.key, v.def))
		if err != nil || d <= 0 {
			return c, fmt.Errorf("invalid %s", v.key)
		}
		*v.dst = d
	}
	n, err := strconv.Atoi(env("RELAY_BATCH", "100"))
	if err != nil || n < 1 {
		return c, errors.New("invalid RELAY_BATCH")
	}
	c.Batch = n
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
		return c, errors.New("invalid LOG_LEVEL")
	}
	return c, nil
}
