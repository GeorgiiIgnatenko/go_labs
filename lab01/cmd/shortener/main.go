package main

import (
	"log/slog"
	"net/http"
	"os"
	"time"

	"urlshortener/internal/config"
	"urlshortener/internal/httpapi"
	"urlshortener/internal/storage"
)

func main() {
	c, err := config.Load()
	if err != nil {
		slog.Error("configuration", "error", err)
		os.Exit(1)
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: c.Level}))
	server := http.Server{Addr: c.Addr, Handler: httpapi.New(c, storage.New(), logger), ReadHeaderTimeout: 5 * time.Second}
	if err := server.ListenAndServe(); err != nil {
		logger.Error("HTTP_ADDR listen failed", "error", err)
		os.Exit(1)
	}
}
