// Package httpserver запускает HTTP-сервер и останавливает его по отмене
// контекста.
package httpserver

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"
)

// Run обслуживает addr, пока не отменён ctx, затем дожидается начатых
// запросов не дольше shutdownTimeout.
func Run(ctx context.Context, addr string, handler http.Handler, shutdownTimeout time.Duration) error {
	srv := &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
		// Ошибки самого сервера (обрыв соединения, неверный запрос) идут
		// в логгер slog по умолчанию — тот, что задан slog.SetDefault.
		ErrorLog: slog.NewLogLogger(slog.Default().Handler(), slog.LevelError),
	}
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.ListenAndServe() }()

	select {
	case err := <-serveErr:
		return fmt.Errorf("сервер: %w", err)
	case <-ctx.Done():
	}

	// Срок остановки отсчитывается от сигнала; отменённый ctx его не прерывает.
	deadline, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(deadline); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("остановка: запросы не завершились за %v", shutdownTimeout)
	}
	return nil
}
