package weatherapi

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"weather/internal/config"
	"weather/internal/provider"
)

type entry struct {
	forecast provider.Forecast
	saved    time.Time
}
type summary struct {
	provider.Forecast
	Source string `json:"source"`
}
type response struct {
	http.ResponseWriter
	status int
}

func (w *response) WriteHeader(code int) { w.status = code; w.ResponseWriter.WriteHeader(code) }
func reply(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func New(c config.Config, client provider.Client) http.Handler {
	var mu sync.Mutex
	cache := make(map[string]entry)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /weather", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), c.Budget)
		defer cancel()
		city := strings.TrimSpace(r.URL.Query().Get("city"))
		if city == "" {
			reply(w, 400, map[string]string{"error": "missing city"})
			return
		}
		f, err := client.Forecast(ctx, city)
		if err == nil {
			mu.Lock()
			cache[city] = entry{f, time.Now()}
			mu.Unlock()
			reply(w, 200, summary{f, "provider"})
			return
		}
		if errors.Is(err, provider.ErrNotFound) {
			reply(w, 404, map[string]string{"error": "city not found"})
			return
		}
		mu.Lock()
		cached, ok := cache[city]
		age := time.Since(cached.saved)
		if ok && age > c.TTL {
			delete(cache, city)
			ok = false
		}
		mu.Unlock()
		if ok {
			slog.Warn("cache fallback", "city", city, "age_ms", age.Milliseconds())
			reply(w, 200, summary{cached.forecast, "cache"})
			return
		}
		reply(w, 503, map[string]string{"error": "provider unavailable"})
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		out := &response{w, 200}
		mux.ServeHTTP(out, r)
		slog.Info("request", "method", r.Method, "path", r.URL.Path, "status", out.status, "duration_ms", time.Since(start).Milliseconds())
	})
}
