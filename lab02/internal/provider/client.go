package provider

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

type client struct {
	cfg        Config
	slots      chan struct{}
	http       *http.Client
	mu         sync.Mutex
	failures   int
	openUntil  time.Time
	probing    bool
	generation uint64
}

func (c *client) admit() (uint64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.openUntil.IsZero() {
		if time.Now().Before(c.openUntil) || c.probing {
			return 0, false
		}
		c.probing = true
	}
	return c.generation, true
}

func (c *client) finish(generation uint64, failed bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if generation != c.generation {
		return
	}
	if failed {
		c.failures++
		if c.probing || c.failures >= c.cfg.Breaker.Failures {
			c.openUntil = time.Now().Add(c.cfg.Breaker.Cooldown)
			c.generation++
			slog.Warn("breaker opened")
		}
	} else {
		c.failures = 0
		c.openUntil = time.Time{}
	}
	c.probing = false
}

func (c *client) Forecast(ctx context.Context, city string) (Forecast, error) {
	delay := 10 * time.Millisecond
	for attempt := 0; ; attempt++ {
		f, retry, err := c.attempt(ctx, city)
		if !retry || attempt >= c.cfg.RetryMax {
			return f, err
		}
		c.mu.Lock()
		open := !c.openUntil.IsZero()
		c.mu.Unlock()
		if open {
			return Forecast{}, ErrUnavailable
		}
		select {
		case <-ctx.Done():
			return Forecast{}, ErrUnavailable
		case <-time.After(delay + rand.N(delay)):
		}
		delay = min(2*delay, 250*time.Millisecond)
	}
}

func (c *client) attempt(ctx context.Context, city string) (Forecast, bool, error) {
	select {
	case <-ctx.Done():
		return Forecast{}, false, ErrUnavailable
	case c.slots <- struct{}{}:
	}
	defer func() { <-c.slots }()
	if ctx.Err() != nil {
		return Forecast{}, false, ErrUnavailable
	}
	generation, ok := c.admit()
	if !ok {
		return Forecast{}, false, ErrUnavailable
	}
	ctxAttempt, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
	defer cancel()
	f, retry, err := c.fetch(ctxAttempt, city)
	c.finish(generation, errors.Is(err, ErrUnavailable))
	return f, retry, err
}

func (c *client) fetch(ctx context.Context, city string) (Forecast, bool, error) {
	endpoint := strings.TrimRight(c.cfg.BaseURL, "/") + "/forecast?city=" + url.QueryEscape(city)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return Forecast{}, false, ErrUnavailable
	}
	res, err := c.http.Do(req)
	if err != nil {
		return Forecast{}, true, ErrUnavailable
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode == 404 {
		return Forecast{}, false, ErrNotFound
	}
	if res.StatusCode != 200 {
		return Forecast{}, res.StatusCode >= 500, ErrUnavailable
	}
	var f Forecast
	if err := json.NewDecoder(res.Body).Decode(&f); err != nil {
		return Forecast{}, ctx.Err() != nil, ErrUnavailable
	}
	return f, false, nil
}
