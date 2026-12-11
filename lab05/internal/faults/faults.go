// Package faults встраивает в сервисы управляемые возмущения: задержку,
// ошибку и ограничение числа одновременных обращений.
//
// Правила хранит контроллер возмущений (cmd/chaos). Watch раз в полсекунды
// забирает правила своего сервиса; Server применяет их к входящим запросам,
// Transport — к исходящим обращениям.
//
// Пакет — инструмент проверки и защиты. В пайплайне курса он подменяется
// копией курса, поэтому правки в нём на результат не влияют.
package faults

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Rule — одно возмущение.
type Rule struct {
	Service string `json:"service"`
	// Side: "server" — входящие запросы сервиса, "client" — его обращения
	// к другим сервисам.
	Side string `json:"side"`
	// Path — префикс пути запроса; пусто — любой путь.
	Path string `json:"path,omitempty"`
	// Query — параметры запроса, которые должны совпасть.
	Query map[string]string `json:"query,omitempty"`
	// Peer — для Side "client": имя хоста, к которому обращение.
	Peer string `json:"peer,omitempty"`

	LatencyMS int `json:"latency_ms,omitempty"`
	// Rate — доля запросов, получающих задержку; 0 — все.
	Rate float64 `json:"rate,omitempty"`
	// ErrorRate — доля запросов, завершающихся отказом: на стороне сервера —
	// ответом 500, на стороне клиента — обрывом соединения.
	ErrorRate float64 `json:"error_rate,omitempty"`
	// Pool — для Side "client": не больше Pool обращений одновременно,
	// остальные ждут очереди.
	Pool int `json:"pool,omitempty"`
}

var current atomic.Pointer[[]Rule]

// Watch забирает правила сервиса у контроллера, пока не отменён ctx.
// Если контроллер не отвечает, действуют последние полученные правила.
func Watch(ctx context.Context, service, chaosURL string) {
	if chaosURL == "" {
		return
	}
	client := &http.Client{Timeout: time.Second}
	url := strings.TrimRight(chaosURL, "/") + "/v1/state?service=" + service
	go func() {
		t := time.NewTicker(500 * time.Millisecond)
		defer t.Stop()
		for {
			if rules, err := fetch(ctx, client, url); err == nil {
				current.Store(&rules)
			}
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
		}
	}()
}

func fetch(ctx context.Context, client *http.Client, url string) ([]Rule, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, errors.New(resp.Status)
	}
	var state struct {
		S string `json:"s"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&state); err != nil {
		return nil, err
	}
	raw, err := base64.StdEncoding.DecodeString(state.S)
	if err != nil {
		return nil, err
	}
	var rules []Rule
	return rules, json.Unmarshal(raw, &rules)
}

func rules() []Rule {
	if p := current.Load(); p != nil {
		return *p
	}
	return nil
}

func matches(rule Rule, r *http.Request) bool {
	if rule.Path != "" && !strings.HasPrefix(r.URL.Path, rule.Path) {
		return false
	}
	q := r.URL.Query()
	for k, v := range rule.Query {
		if q.Get(k) != v {
			return false
		}
	}
	return true
}

func hit(rate float64) bool { return rate > 0 && rand.Float64() < rate }

func delay(rule Rule) time.Duration {
	if rule.LatencyMS <= 0 {
		return 0
	}
	if rule.Rate > 0 && rand.Float64() >= rule.Rate {
		return 0
	}
	return time.Duration(rule.LatencyMS) * time.Millisecond
}

func sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Server применяет правила стороны "server" к входящим запросам и передаёт
// запрос дальше тем же значением *http.Request.
func Server(service string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Сбор метрик Prometheus возмущениям не подвергается.
		if r.URL.Path == "/metrics" {
			next.ServeHTTP(w, r)
			return
		}
		for _, rule := range rules() {
			if rule.Service != service || rule.Side != "server" || !matches(rule, r) {
				continue
			}
			// Если возмущение оборвёт запрос, мультиплексор до него не дойдёт.
			// Шаблон маршрута ставится заранее, чтобы задержка и отказ попали
			// в метрики своего маршрута.
			if mux, ok := next.(*http.ServeMux); ok && r.Pattern == "" {
				_, r.Pattern = mux.Handler(r)
			}
			if sleep(r.Context(), delay(rule)) != nil {
				return
			}
			if hit(rule.ErrorRate) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte(`{"error":"внутренняя ошибка"}` + "\n"))
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

// Transport применяет правила стороны "client" к обращениям сервиса.
func Transport(service string, base http.RoundTripper) http.RoundTripper {
	if base == nil {
		base = http.DefaultTransport
	}
	return &transport{service: service, base: base, pools: map[int]chan struct{}{}}
}

type transport struct {
	service string
	base    http.RoundTripper

	mu    sync.Mutex
	pools map[int]chan struct{}
}

// errReset — обрыв соединения, который видит клиент.
var errReset = errors.New("read: connection reset by peer")

func (t *transport) RoundTrip(r *http.Request) (*http.Response, error) {
	for _, rule := range rules() {
		if rule.Service != t.service || rule.Side != "client" || !matches(rule, r) {
			continue
		}
		if rule.Peer != "" && r.URL.Hostname() != rule.Peer {
			continue
		}
		if rule.Pool > 0 {
			slots := t.pool(rule.Pool)
			select {
			case slots <- struct{}{}:
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
			resp, err := t.round(rule, r)
			if err != nil || resp == nil {
				<-slots
				return resp, err
			}
			// Место в очереди освобождается, когда прочитан ответ:
			// так работает и ограничение соединений в http.Transport.
			resp.Body = &releaseBody{ReadCloser: resp.Body, release: func() { <-slots }}
			return resp, nil
		}
		return t.round(rule, r)
	}
	return t.base.RoundTrip(r)
}

func (t *transport) round(rule Rule, r *http.Request) (*http.Response, error) {
	if err := sleep(r.Context(), delay(rule)); err != nil {
		return nil, err
	}
	if hit(rule.ErrorRate) {
		return nil, errReset
	}
	return t.base.RoundTrip(r)
}

func (t *transport) pool(n int) chan struct{} {
	t.mu.Lock()
	defer t.mu.Unlock()
	p, ok := t.pools[n]
	if !ok {
		p = make(chan struct{}, n)
		t.pools[n] = p
	}
	return p
}

type releaseBody struct {
	io.ReadCloser
	once    sync.Once
	release func()
}

func (b *releaseBody) Close() error {
	err := b.ReadCloser.Close()
	b.once.Do(b.release)
	return err
}
