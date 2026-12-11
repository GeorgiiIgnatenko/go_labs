package httpapi

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/url"
	"time"

	"urlshortener/internal/config"
	"urlshortener/internal/storage"
)

type response struct {
	http.ResponseWriter
	status int
}

func (w *response) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func reply(w http.ResponseWriter, status int, value map[string]string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func New(c config.Config, s storage.Storage, logger *slog.Logger) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /links", func(w http.ResponseWriter, r *http.Request) {
		var input struct {
			URL string `json:"url"`
		}
		decoder := json.NewDecoder(r.Body)
		if decoder.Decode(&input) != nil || !errors.Is(decoder.Decode(new(any)), io.EOF) {
			reply(w, 400, map[string]string{"error": "invalid JSON"})
			return
		}
		u, err := url.Parse(input.URL)
		if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") {
			reply(w, 400, map[string]string{"error": "invalid URL"})
			return
		}
		const alphabet = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
		for range 5 {
			buf := make([]byte, c.CodeLength)
			for i := range buf {
				buf[i] = alphabet[rand.IntN(len(alphabet))]
			}
			code := string(buf)
			err = s.Save(code, input.URL)
			if errors.Is(err, storage.ErrCodeTaken) {
				continue
			}
			if err != nil {
				break
			}
			reply(w, 201, map[string]string{"code": code, "short_url": c.BaseURL + "/r/" + code})
			return
		}
		reply(w, 500, map[string]string{"error": "could not save link"})
	})
	mux.HandleFunc("GET /r/{code}", func(w http.ResponseWriter, r *http.Request) {
		target, ok := s.Lookup(r.PathValue("code"))
		if !ok {
			reply(w, 404, map[string]string{"error": "code not found"})
			return
		}
		w.Header().Set("Location", target)
		w.WriteHeader(http.StatusFound)
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		out := &response{w, 200}
		mux.ServeHTTP(out, r)
		logger.Info("request", "method", r.Method, "path", r.URL.Path, "status", out.status, "duration_ms", time.Since(start).Milliseconds())
	})
}
