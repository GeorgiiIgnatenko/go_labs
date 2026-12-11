// Package shop — витрина: принимает запросы покупателей и обращается
// к сервису цен.
package shop

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"storefront/internal/obs"
)

// pricingTimeout — срок обращения к сервису цен. Он больше суммы трёх
// попыток сервиса цен к складу.
const pricingTimeout = 4 * time.Second

// Server — обработчики витрины.
type Server struct {
	pricingURL string
	client     *http.Client
}

// New создаёт витрину. client — клиент для обращений к сервису цен.
func New(pricingURL string, client *http.Client) *Server {
	return &Server{pricingURL: pricingURL, client: client}
}

// Register регистрирует маршруты витрины.
func (s *Server) Register(mux *http.ServeMux) {
	mux.HandleFunc("GET /products/{sku}", s.product)
	mux.HandleFunc("GET /quote", s.quote)
}

func (s *Server) product(w http.ResponseWriter, r *http.Request) {
	sku := r.PathValue("sku")
	s.relay(w, r, s.pricingURL+"/prices/"+url.PathEscape(sku))
}

func (s *Server) quote(w http.ResponseWriter, r *http.Request) {
	obs.Fields(r.Context(), "sku", r.URL.Query().Get("sku"), "city", r.URL.Query().Get("city"))
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || token == "" {
		writeError(w, http.StatusUnauthorized, "нужен заголовок Authorization: Bearer …")
		return
	}
	q := r.URL.Query()
	sku, city := q.Get("sku"), q.Get("city")
	qty, err := strconv.Atoi(q.Get("qty"))
	if sku == "" || city == "" || err != nil || qty < 1 {
		writeError(w, http.StatusBadRequest, "нужны sku, city и qty ≥ 1")
		return
	}
	params := url.Values{}
	params.Set("qty", strconv.Itoa(qty))
	params.Set("city", city)
	params.Set("user", r.Header.Get("X-User-ID"))
	s.relay(w, r, s.pricingURL+"/quotes/"+url.PathEscape(sku)+"?"+params.Encode())
}

// relay передаёт ответ сервиса цен покупателю. Ответы 4xx передаются как есть,
// отказ сервиса цен превращается в 502.
func (s *Server) relay(w http.ResponseWriter, r *http.Request, target string) {
	ctx, cancel := context.WithTimeout(r.Context(), pricingTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "внутренняя ошибка")
		return
	}
	resp, err := s.client.Do(req)
	if err != nil {
		obs.Logger(r.Context()).Warn("shop: сервис цен", "error", err)
		writeError(w, http.StatusBadGateway, "сервис цен недоступен")
		return
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 500 {
		obs.Logger(r.Context()).Warn("shop: сервис цен ответил", "status", resp.StatusCode)
		writeError(w, http.StatusBadGateway, "сервис цен недоступен")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}
