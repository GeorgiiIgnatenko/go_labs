package config

import (
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	Addr, Topic, Group, DLQ, Gateway, Redis string
	Brokers                                 []string
	Timeout, Base, MaxDelay, TTL, Shutdown  time.Duration
	Workers                                 int
	Level                                   slog.Level
}

func env(k, v string) string {
	if s, ok := os.LookupEnv(k); ok {
		return s
	}
	return v
}
func Load() (Config, error) {
	c := Config{Addr: env("HTTP_ADDR", ":8080"), Topic: env("KAFKA_TOPIC", "charges"), Group: env("KAFKA_GROUP", "notifier"), DLQ: env("DLQ_TOPIC", "charges.dlq"), Gateway: strings.TrimRight(env("GATEWAY_URL", "http://localhost:9090"), "/"), Redis: os.Getenv("REDIS_ADDR")}
	if c.Addr == "" || c.Redis == "" || c.Topic == "" || c.Group == "" || c.DLQ == "" || c.DLQ == c.Topic {
		return c, errors.New("invalid address, Redis or Kafka configuration")
	}
	for _, b := range strings.Split(os.Getenv("KAFKA_BROKERS"), ",") {
		b = strings.TrimSpace(b)
		if b == "" {
			return c, errors.New("missing KAFKA_BROKERS")
		}
		c.Brokers = append(c.Brokers, b)
	}
	u, err := url.Parse(c.Gateway)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return c, errors.New("invalid GATEWAY_URL")
	}
	for _, v := range []struct {
		key, def string
		dest     *time.Duration
	}{
		{"GATEWAY_TIMEOUT", "1s", &c.Timeout}, {"RETRY_BASE", "100ms", &c.Base}, {"RETRY_MAX_DELAY", "5s", &c.MaxDelay}, {"DEDUP_TTL", "168h", &c.TTL}, {"SHUTDOWN_TIMEOUT", "5s", &c.Shutdown},
	} {
		d, err := time.ParseDuration(env(v.key, v.def))
		if err != nil || d <= 0 {
			return c, fmt.Errorf("invalid %s", v.key)
		}
		*v.dest = d
	}
	if c.Timeout >= c.Shutdown || c.Base > c.MaxDelay {
		return c, errors.New("invalid gateway or retry deadlines")
	}
	c.Workers, err = strconv.Atoi(env("WORKERS", "4"))
	if err != nil || c.Workers < 1 {
		return c, errors.New("invalid WORKERS")
	}
	switch env("LOG_LEVEL", "info") {
	case "info":
		c.Level = slog.LevelInfo
	case "debug":
		c.Level = slog.LevelDebug
	case "warn":
		c.Level = slog.LevelWarn
	case "error":
		c.Level = slog.LevelError
	default:
		return c, errors.New("invalid LOG_LEVEL")
	}
	return c, nil
}
