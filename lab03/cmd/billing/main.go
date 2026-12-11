package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"billing/internal/billing"
	"billing/internal/broker"
	"billing/internal/config"
	"billing/internal/storage"
)

func main() {
	if err := run(); err != nil {
		slog.Error("billing", "error", err)
		os.Exit(1)
	}
}
func run() error {
	c, err := config.Load()
	if err != nil {
		return err
	}
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: c.Level})))
	root := context.Background()
	signals, stop := signal.NotifyContext(root, syscall.SIGTERM, os.Interrupt)
	defer stop()
	db, err := pgxpool.New(root, c.Database)
	if err != nil {
		return err
	}
	pub, err := broker.New(c.Brokers, c.Topic)
	if err != nil {
		return err
	}
	server := &http.Server{Addr: c.Addr, Handler: billing.Handler(storage.Store{DB: db, TTL: c.TTL}), ReadHeaderTimeout: 5 * time.Second}
	var listen net.ListenConfig
	ln, err := listen.Listen(signals, "tcp", c.Addr)
	if err != nil {
		return err
	}
	relayDone := make(chan struct{})
	go func() { defer close(relayDone); billing.Relay(root, signals.Done(), db, pub, c.Interval, c.Batch) }()
	served := make(chan error, 1)
	go func() { served <- server.Serve(ln) }()
	select {
	case err := <-served:
		return err
	case <-signals.Done():
	}
	slog.Info("shutdown started")
	ctx, cancel := context.WithTimeout(root, c.Shutdown)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		if err := server.Shutdown(ctx); err != nil {
			done <- err
			return
		}
		<-relayDone
		db.Close()
		pub.Close()
		done <- nil
	}()
	select {
	case <-ctx.Done():
		return errors.New("shutdown timeout")
	case err := <-done:
		if err == nil {
			slog.Info("shutdown complete")
		}
		return err
	}
}
