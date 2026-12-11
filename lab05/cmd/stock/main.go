package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"storefront/internal/config"
	"storefront/internal/faults"
	"storefront/internal/httpserver"
	"storefront/internal/obs"
	"storefront/internal/stock"
)

func main() {
	cfg, err := config.Load(":8082", "")
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel})))
	if err != nil {
		slog.Error("service failed", "error", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	faults.Watch(ctx, "stock", cfg.ChaosURL)

	mux := http.NewServeMux()
	stock.New().Register(mux)
	handler := obs.Server(faults.Server("stock", mux))

	slog.Info("listening", "addr", cfg.HTTPAddr)
	if err := httpserver.Run(ctx, cfg.HTTPAddr, handler, cfg.ShutdownTimeout); err != nil {
		slog.Error("service failed", "error", err)
		os.Exit(1)
	}
	slog.Info("stopped")
}
