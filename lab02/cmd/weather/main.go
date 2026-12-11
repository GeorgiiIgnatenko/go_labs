package main

import (
	"log/slog"
	"net/http"
	"os"
	"time"

	"weather/internal/config"
	"weather/internal/provider"
	"weather/internal/weatherapi"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		slog.Error("configuration", "error", err)
		os.Exit(1)
	}
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.Level})))
	server := http.Server{Addr: cfg.Addr, Handler: weatherapi.New(cfg, provider.New(cfg.Provider)), ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 60 * time.Second}
	if err := server.ListenAndServe(); err != nil {
		slog.Error("HTTP_ADDR", "error", err)
		os.Exit(1)
	}
}
