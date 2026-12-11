package provider

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestBreakerRecovery(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) <= 2 {
			w.WriteHeader(503)
			return
		}
		_, _ = w.Write([]byte(`{"city":"Tomsk","temp_c":3}`))
	}))
	defer server.Close()
	c := New(Config{BaseURL: server.URL, Timeout: time.Second, RetryMax: 2, Concurrency: 1, Breaker: BreakerConfig{Failures: 2, Cooldown: time.Hour}}).(*client)
	for range 2 {
		if _, err := c.Forecast(t.Context(), "Tomsk"); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("unexpected error %v", err)
		}
	}
	if calls.Load() != 2 {
		t.Fatalf("requests while open: %d", calls.Load())
	}
	c.openUntil = time.Now().Add(-time.Second)
	for range 2 {
		f, err := c.Forecast(t.Context(), "Tomsk")
		if err != nil || f.City != "Tomsk" {
			t.Fatalf("forecast after recovery: %v %v", f, err)
		}
	}
}

func TestBudget(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	defer server.Close()
	c := New(Config{BaseURL: server.URL, Timeout: time.Second, RetryMax: 2, Concurrency: 1, Breaker: BreakerConfig{Failures: 5, Cooldown: time.Second}})
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := c.Forecast(ctx, "Tomsk"); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("unexpected error %v", err)
	}
	if time.Since(start) > 500*time.Millisecond {
		t.Fatal("attempt exceeded request budget")
	}
}
