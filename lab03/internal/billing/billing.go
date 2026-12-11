package billing

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"billing/internal/storage"
)

type response struct {
	http.ResponseWriter
	status int
}

func (w *response) WriteHeader(status int) { w.status = status; w.ResponseWriter.WriteHeader(status) }
func reply(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
func failure(w http.ResponseWriter, err error) {
	status := 500
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		status = 404
	case errors.Is(err, storage.ErrConflict):
		status = 409
	case errors.Is(err, storage.ErrFunds):
		status = 422
	default:
		slog.Error("database", "error", err)
	}
	reply(w, status, map[string]string{"error": http.StatusText(status)})
}
func Handler(s storage.Store) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /charges", func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
		var input struct {
			Account string `json:"account_id"`
			Amount  int64  `json:"amount"`
		}
		dec := json.NewDecoder(r.Body)
		if key == "" || dec.Decode(&input) != nil || !errors.Is(dec.Decode(new(any)), io.EOF) || strings.TrimSpace(input.Account) == "" || input.Amount <= 0 {
			reply(w, 400, map[string]string{"error": "invalid charge"})
			return
		}
		charge, replay, err := s.Debit(r.Context(), key, input.Account, input.Amount)
		if err != nil {
			failure(w, err)
			return
		}
		if replay {
			w.Header().Set("Idempotency-Replayed", "true")
			slog.Info("replay", "idempotency_key", key)
		}
		reply(w, 200, charge)
	})
	mux.HandleFunc("GET /accounts/{id}", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		balance, err := s.Balance(r.Context(), id)
		if err != nil {
			failure(w, err)
			return
		}
		reply(w, 200, map[string]any{"account_id": id, "balance": balance})
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		out := &response{w, 200}
		mux.ServeHTTP(out, r)
		slog.Info("request", "method", r.Method, "path", r.URL.Path, "status", out.status, "duration_ms", time.Since(start).Milliseconds())
	})
}
