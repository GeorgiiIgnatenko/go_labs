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
	"storefront/internal/pricing"
)

func main() {
	cfg, err := config.Load(":8081", "STOCK_URL")
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel})))
	if err != nil {
		slog.Error("service failed", "error", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	faults.Watch(ctx, "pricing", cfg.ChaosURL)
	client := &http.Client{Transport: obs.Transport{Base: faults.Transport("pricing", http.DefaultTransport)}}

	mux := http.NewServeMux()
	pricing.New(cfg.UpstreamURL, client).Register(mux)
	handler := obs.Server(faults.Server("pricing", mux))

	slog.Info("listening", "addr", cfg.HTTPAddr)
	if err := httpserver.Run(ctx, cfg.HTTPAddr, handler, cfg.ShutdownTimeout); err != nil {
		slog.Error("service failed", "error", err)
		os.Exit(1)
	}
	slog.Info("stopped")
}
