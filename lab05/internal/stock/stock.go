// Package stock — склад: остатки товаров и склад, из которого везти в город.
package stock

import (
	"encoding/json"
	"math/rand/v2"
	"net/http"
	"time"

	"storefront/internal/catalog"
	"storefront/internal/obs"
)

// Server — обработчики склада.
type Server struct{}

// New создаёт склад.
func New() *Server { return &Server{} }

// Register регистрирует маршруты склада.
func (s *Server) Register(mux *http.ServeMux) {
	mux.HandleFunc("GET /stock/{sku}", s.stock)
}

// Answer — ответ склада.
type Answer struct {
	SKU       string `json:"sku"`
	City      string `json:"city"`
	Warehouse string `json:"warehouse"`
	Available int    `json:"available"`
	Days      int    `json:"days"`
}

func (s *Server) stock(w http.ResponseWriter, r *http.Request) {
	sku := r.PathValue("sku")
	city := r.URL.Query().Get("city")
	obs.Fields(r.Context(), "sku", sku, "city", city)

	if !catalog.Known(sku) {
		writeError(w, http.StatusNotFound, "товара нет в каталоге")
		return
	}
	routes, ok := catalog.Cities[city]
	if !ok {
		writeError(w, http.StatusBadRequest, "неизвестный город")
		return
	}

	// Поиск по складам: от 20 до 80 мс.
	work := time.Duration(20+rand.IntN(61)) * time.Millisecond
	select {
	case <-time.After(work):
	case <-r.Context().Done():
		return
	}

	ans := Answer{SKU: sku, City: city}
	for _, route := range routes {
		if n := catalog.Available(sku, route.Warehouse); n > 0 {
			ans.Warehouse, ans.Available, ans.Days = route.Warehouse, n, route.Days
			break
		}
	}
	writeJSON(w, http.StatusOK, ans)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
