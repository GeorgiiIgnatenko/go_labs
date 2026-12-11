package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"notifier/internal/broker"
	"notifier/internal/config"
	"notifier/internal/notifier"
)

func main() {
	if err := run(); err != nil {
		slog.Error("notifier failed", "error", err)
		os.Exit(1)
	}
}
func run() error {
	c, err := config.Load()
	if err != nil {
		return err
	}
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: c.Level})))
	consumer, err := broker.NewConsumer(c.Brokers, c.Group, c.Topic)
	if err != nil {
		return err
	}
	dlq, err := broker.NewProducer(c.Brokers, c.DLQ)
	if err != nil {
		return err
	}
	cache := redis.NewClient(&redis.Options{Addr: c.Redis, ContextTimeoutEnabled: true})
	s := notifier.Service{Cfg: c, Consumer: consumer, DLQ: dlq, Redis: cache}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /stats", s.Stats)
	server := http.Server{Addr: c.Addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	served := make(chan error, 1)
	go func() { served <- server.ListenAndServe() }()
	done := make(chan error, 1)
	go func() { err := s.Run(ctx); consumer.Close(); dlq.Close(); _ = cache.Close(); done <- err }()
	select {
	case err := <-served:
		return err
	case err := <-done:
		if err != nil {
			return err
		}
		slog.Info("shutdown complete")
		return nil
	case <-ctx.Done():
	}
	slog.Info("shutdown started")
	deadline, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.Shutdown)
	defer cancel()
	if err := server.Shutdown(deadline); err != nil {
		return err
	}
	select {
	case err := <-done:
		slog.Info("shutdown complete")
		return err
	case <-deadline.Done():
		return errors.New("shutdown timeout")
	}
}
