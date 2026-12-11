// Команда load — генератор нагрузки на витрину. Шлёт запросы покупателей
// с постоянной частотой и считает, что увидел клиент.
//
// Инструмент проверки и защиты: в пайплайне курса подменяется копией курса.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	mrand "math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"storefront/internal/catalog"
)

// Users — число покупателей: u-00001 … u-10000.
const users = 10000

var duration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
	Name:    "load_request_duration_seconds",
	Help:    "Время ответа витрины, как его видит генератор нагрузки.",
	Buckets: []float64{.01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10},
}, []string{"route", "code"})

func main() {
	shopURL := env("SHOP_URL", "http://localhost:8080")
	addr := env("HTTP_ADDR", ":8089")
	rps, err := strconv.Atoi(env("RPS", "20"))
	if err != nil || rps < 0 {
		log.Fatalf("load: RPS: целое ≥ 0, получено %q", os.Getenv("RPS"))
	}
	token := env("TOKEN", "")
	if token == "" {
		b := make([]byte, 12)
		_, _ = rand.Read(b)
		token = "tok-" + hex.EncodeToString(b)
	}

	reg := prometheus.NewRegistry()
	reg.MustRegister(duration)

	var rate atomic.Int64
	rate.Store(int64(rps))

	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("GET /admin/rate", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]int64{"rps": rate.Load()})
	})
	mux.HandleFunc("POST /admin/rate", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			RPS *int64 `json:"rps"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.RPS == nil || *req.RPS < 0 || *req.RPS > 500 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": `нужно {"rps": N}, N от 0 до 500`})
			return
		}
		rate.Store(*req.RPS)
		log.Printf("load: частота %d в секунду", *req.RPS)
		writeJSON(w, http.StatusOK, map[string]int64{"rps": *req.RPS})
	})
	go func() {
		srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatal(err)
		}
	}()

	g := &generator{
		shop:   shopURL,
		token:  token,
		client: &http.Client{Timeout: 10 * time.Second},
		zipf:   mrand.NewZipf(mrand.New(mrand.NewPCG(1, 2)), 1.1, 4, catalog.Products-1),
		slots:  make(chan struct{}, 200),
	}
	log.Printf("load: витрина %s, частота %d в секунду", shopURL, rps)
	g.run(&rate)
}

type generator struct {
	shop   string
	token  string
	client *http.Client
	zipf   *mrand.Zipf
	slots  chan struct{}
}

// run шлёт запросы с частотой rate. Частота читается заново раз в 100 мс,
// запросы внутри этого окна распределены равномерно.
func (g *generator) run(rate *atomic.Int64) {
	var debt float64
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for range tick.C {
		debt += float64(rate.Load()) / 100
		for ; debt >= 1; debt-- {
			select {
			case g.slots <- struct{}{}:
				target, route := g.next()
				go func() {
					defer func() { <-g.slots }()
					g.do(target, route)
				}()
			default:
				// Витрина не успевает: генератор не копит запросы сверх 200.
			}
		}
	}
}

// next выбирает запрос: 70 % — расчёт заказа, 30 % — карточка товара.
// Около 2 % запросов — к товару, которого нет, около 2 % заказов —
// на количество, которого нет на складе.
func (g *generator) next() (string, string) {
	sku := catalog.SKU(int(g.zipf.Uint64()) + 1)
	if mrand.IntN(50) == 0 {
		sku = "sku-999"
	}
	if mrand.IntN(10) < 3 {
		return g.shop + "/products/" + sku, "products"
	}
	qty := 1 + mrand.IntN(3)
	if mrand.IntN(50) == 0 {
		qty = 50
	}
	q := url.Values{}
	q.Set("sku", sku)
	q.Set("qty", strconv.Itoa(qty))
	q.Set("city", catalog.CityNames[mrand.IntN(len(catalog.CityNames))])
	return g.shop + "/quote?" + q.Encode(), "quote"
}

func (g *generator) do(target, route string) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return
	}
	req.Header.Set("Authorization", "Bearer "+g.token)
	req.Header.Set("X-User-ID", fmt.Sprintf("u-%05d", 1+mrand.IntN(users)))

	start := time.Now()
	code := "error"
	resp, err := g.client.Do(req)
	if err == nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		code = strconv.Itoa(resp.StatusCode)
	}
	duration.WithLabelValues(route, code).Observe(time.Since(start).Seconds())
}

func env(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
