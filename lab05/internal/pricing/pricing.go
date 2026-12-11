// Package pricing — сервис цен: цена товара и расчёт заказа с доставкой.
package pricing

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"storefront/internal/catalog"
	"storefront/internal/obs"
)

// Попытки обращения к складу: срок одной и число.
const (
	stockTimeout  = time.Second
	stockAttempts = 3
	stockBackoff  = 50 * time.Millisecond
)

// Server — обработчики сервиса цен.
type Server struct {
	stockURL string
	client   *http.Client
}

// New создаёт сервис цен. client — клиент для обращений к складу.
func New(stockURL string, client *http.Client) *Server {
	return &Server{stockURL: stockURL, client: client}
}

// Register регистрирует маршруты сервиса цен.
func (s *Server) Register(mux *http.ServeMux) {
	mux.HandleFunc("GET /prices/{sku}", s.price)
	mux.HandleFunc("GET /quotes/{sku}", s.quote)
}

// Quote — расчёт заказа.
type Quote struct {
	SKU       string `json:"sku"`
	Qty       int    `json:"qty"`
	City      string `json:"city"`
	Warehouse string `json:"warehouse"`
	Days      int    `json:"days"`
	Price     int    `json:"price"`
	Discount  int    `json:"discount"`
	Delivery  int    `json:"delivery"`
	Total     int    `json:"total"`
}

func (s *Server) price(w http.ResponseWriter, r *http.Request) {
	sku := r.PathValue("sku")
	if !catalog.Known(sku) {
		writeError(w, http.StatusNotFound, "товара нет в каталоге")
		return
	}
	// Чтение прайс-листа: от 2 до 8 мс.
	if !pause(r.Context(), time.Duration(2+rand.IntN(7))*time.Millisecond) {
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"sku": sku, "price": catalog.Price(sku)})
}

func (s *Server) quote(w http.ResponseWriter, r *http.Request) {
	sku := r.PathValue("sku")
	q := r.URL.Query()
	city, user := q.Get("city"), q.Get("user")
	qty, err := strconv.Atoi(q.Get("qty"))
	if err != nil || qty < 1 || qty > 100 {
		writeError(w, http.StatusBadRequest, "qty: целое от 1 до 100")
		return
	}
	if !catalog.Known(sku) {
		writeError(w, http.StatusNotFound, "товара нет в каталоге")
		return
	}
	if _, ok := catalog.Cities[city]; !ok {
		writeError(w, http.StatusBadRequest, "неизвестный город")
		return
	}

	st, code, err := s.stock(r.Context(), sku, city)
	switch {
	case err != nil:
		obs.Logger(r.Context()).Warn("pricing: склад", "error", err)
		writeError(w, http.StatusBadGateway, "склад недоступен")
		return
	case code == http.StatusNotFound:
		writeError(w, http.StatusNotFound, "товара нет на складе")
		return
	case code != http.StatusOK:
		obs.Logger(r.Context()).Warn("pricing: склад ответил", "status", code)
		writeError(w, http.StatusBadGateway, "склад недоступен")
		return
	}
	if st.Available < qty {
		writeJSON(w, http.StatusConflict, map[string]any{
			"error": "недостаточно на складе", "available": st.Available})
		return
	}

	quote := Quote{
		SKU: sku, Qty: qty, City: city, Warehouse: st.Warehouse, Days: st.Days,
		Price: catalog.Price(sku) * qty, Delivery: 200 * st.Days,
	}
	// Постоянным покупателям — скидка 5 %.
	if strings.HasSuffix(user, "7") {
		quote.Discount = quote.Price / 20
	}
	quote.Total = quote.Price - quote.Discount + quote.Delivery
	writeJSON(w, http.StatusOK, quote)
}

type stockAnswer struct {
	Warehouse string `json:"warehouse"`
	Available int    `json:"available"`
	Days      int    `json:"days"`
}

// stock спрашивает склад. Временный отказ — ответ 5xx или ошибка
// соединения — повторяется до stockAttempts раз.
func (s *Server) stock(ctx context.Context, sku, city string) (stockAnswer, int, error) {
	u := s.stockURL + "/stock/" + url.PathEscape(sku) + "?city=" + url.QueryEscape(city)
	var lastErr error
	for attempt := 1; attempt <= stockAttempts; attempt++ {
		if attempt > 1 && !pause(ctx, time.Duration(attempt-1)*stockBackoff) {
			return stockAnswer{}, 0, ctx.Err()
		}
		ans, code, err := s.stockOnce(ctx, u)
		if err == nil && code < 500 {
			return ans, code, nil
		}
		if err == nil {
			err = fmt.Errorf("ответ %d", code)
		}
		lastErr = err
	}
	return stockAnswer{}, 0, fmt.Errorf("%d попытки: %w", stockAttempts, lastErr)
}

func (s *Server) stockOnce(ctx context.Context, u string) (stockAnswer, int, error) {
	ctx, cancel := context.WithTimeout(ctx, stockTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return stockAnswer{}, 0, err
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return stockAnswer{}, 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	var ans stockAnswer
	if resp.StatusCode == http.StatusOK {
		if err := json.NewDecoder(resp.Body).Decode(&ans); err != nil {
			return stockAnswer{}, 0, fmt.Errorf("ответ склада: %w", err)
		}
	}
	return ans, resp.StatusCode, nil
}

func pause(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
