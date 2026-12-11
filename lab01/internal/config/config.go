package config

import (
	"errors"
	"log/slog"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
)

type Config struct {
	Addr       string
	BaseURL    string
	CodeLength int
	Level      slog.Level
}

func env(key, fallback string) string {
	if value, ok := os.LookupEnv(key); ok {
		return value
	}
	return fallback
}

func Load() (Config, error) {
	var c Config
	c.Addr = env("HTTP_ADDR", ":8080")
	_, port, err := net.SplitHostPort(c.Addr)
	if err != nil || port == "" {
		return c, errors.New("invalid HTTP_ADDR")
	}
	c.BaseURL = strings.TrimRight(env("BASE_URL", "http://localhost:8080"), "/")
	u, err := url.Parse(c.BaseURL)
	if err != nil || u.Scheme == "" || u.Hostname() == "" {
		return c, errors.New("invalid BASE_URL")
	}
	c.CodeLength, err = strconv.Atoi(env("CODE_LENGTH", "7"))
	if err != nil || c.CodeLength < 1 {
		return c, errors.New("invalid CODE_LENGTH")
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
		return c, errors.New("invalid LOG_LEVEL")
	}
	return c, nil
}
