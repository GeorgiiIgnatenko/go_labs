// Команда gateway — внешний шлюз отправки писем с управляемыми возмущениями.
// Дан готовым, менять незачем.
//
//	POST /send          принять письмо
//	POST /admin/mode    задать возмущения
//	GET  /admin/stats   счётчики
//	GET  /admin/letters принятые письма в порядке приёма
//	POST /admin/reset   обнулить счётчики и снять возмущения; письма остаются
//
// Каждый принятый запрос — отправленное письмо: повторов шлюз не распознаёт.
// charge_id он использует только для учёта: по нему видно, сколько писем
// ушло повторно.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

func main() {
	addr := os.Getenv("HTTP_ADDR")
	if addr == "" {
		addr = ":9090"
	}
	g := &gateway{perCharge: map[string]int{}}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /send", g.handleSend)
	mux.HandleFunc("POST /admin/mode", g.handleMode)
	mux.HandleFunc("GET /admin/stats", g.handleStats)
	mux.HandleFunc("GET /admin/letters", g.handleLetters)
	mux.HandleFunc("POST /admin/reset", g.handleReset)

	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	log.Info("шлюз запущен", "addr", addr)
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		fmt.Fprintln(os.Stderr, "gateway:", err)
		os.Exit(1)
	}
}

// mode — возмущения шлюза.
type mode struct {
	LatencyMS int     `json:"latency_ms"` // задержка каждого ответа
	ErrorRate float64 `json:"error_rate"` // доля запросов, отвергнутых с 503 до приёма письма
	LoseRate  float64 `json:"lose_rate"`  // доля запросов, где письмо принято, а ответ — 500
	Down      bool    `json:"down"`       // не отвечать и держать соединение
}

type letter struct {
	N         int    `json:"n"` // порядковый номер приёма
	ChargeID  string `json:"charge_id"`
	AccountID string `json:"account_id"`
	Amount    int64  `json:"amount"`
}

type stats struct {
	Requests    int `json:"requests"`      // запросов POST /send
	Letters     int `json:"letters"`       // принятых писем, включая повторные
	Duplicates  int `json:"duplicates"`    // писем сверх первого на один charge_id
	Rejected    int `json:"rejected"`      // ответов 400 и 422
	Errors      int `json:"errors"`        // ответов 503
	Lost        int `json:"lost"`          // письмо принято, ответ 500
	InFlightMax int `json:"in_flight_max"` // максимум одновременных запросов
}

type gateway struct {
	mu        sync.Mutex
	mode      mode
	stats     stats
	inFlight  int
	letters   []letter
	perCharge map[string]int // charge_id → число писем
}

type sendRequest struct {
	ChargeID  string `json:"charge_id"`
	AccountID string `json:"account_id"`
	Amount    int64  `json:"amount"`
}

func (g *gateway) handleSend(w http.ResponseWriter, r *http.Request) {
	g.mu.Lock()
	m := g.mode
	g.stats.Requests++
	g.inFlight++
	if g.inFlight > g.stats.InFlightMax {
		g.stats.InFlightMax = g.inFlight
	}
	g.mu.Unlock()
	defer func() {
		g.mu.Lock()
		g.inFlight--
		g.mu.Unlock()
	}()

	if m.Down {
		// Тело дочитывается: пока оно не прочитано, сервер не замечает,
		// что клиент закрыл соединение, и контекст запроса не отменяется.
		_, _ = io.Copy(io.Discard, http.MaxBytesReader(w, r.Body, 1<<16))
		<-r.Context().Done()
		return
	}
	if m.LatencyMS > 0 {
		select {
		case <-time.After(time.Duration(m.LatencyMS) * time.Millisecond):
		case <-r.Context().Done():
			return
		}
	}

	var req sendRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&req); err != nil {
		g.reject(w, http.StatusBadRequest, "тело не разбирается")
		return
	}
	switch {
	case req.ChargeID == "" || req.AccountID == "" || req.Amount <= 0:
		g.reject(w, http.StatusBadRequest, "нужны charge_id, account_id и положительный amount")
		return
	case strings.HasPrefix(req.AccountID, "blocked-"):
		g.reject(w, http.StatusUnprocessableEntity, "получатель отказался от писем")
		return
	}

	if m.ErrorRate > 0 && rand.Float64() < m.ErrorRate {
		g.mu.Lock()
		g.stats.Errors++
		g.mu.Unlock()
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "шлюз перегружен"})
		return
	}

	g.mu.Lock()
	n := len(g.letters) + 1
	g.letters = append(g.letters, letter{n, req.ChargeID, req.AccountID, req.Amount})
	g.stats.Letters++
	g.perCharge[req.ChargeID]++
	if g.perCharge[req.ChargeID] > 1 {
		g.stats.Duplicates++
	}
	lose := m.LoseRate > 0 && rand.Float64() < m.LoseRate
	if lose {
		g.stats.Lost++
	}
	g.mu.Unlock()

	if lose {
		// Письмо принято, но отправитель об этом не узнает.
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "внутренняя ошибка"})
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"letter": n})
}

func (g *gateway) reject(w http.ResponseWriter, code int, msg string) {
	g.mu.Lock()
	g.stats.Rejected++
	g.mu.Unlock()
	writeJSON(w, code, map[string]string{"error": msg})
}

func (g *gateway) handleMode(w http.ResponseWriter, r *http.Request) {
	var m mode
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&m); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "режим не разбирается: " + err.Error()})
		return
	}
	if m.LatencyMS < 0 || m.ErrorRate < 0 || m.ErrorRate > 1 || m.LoseRate < 0 || m.LoseRate > 1 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "latency_ms ≥ 0, доли — от 0 до 1"})
		return
	}
	g.mu.Lock()
	g.mode = m
	g.mu.Unlock()
	writeJSON(w, http.StatusOK, m)
}

func (g *gateway) handleStats(w http.ResponseWriter, _ *http.Request) {
	g.mu.Lock()
	s := g.stats
	g.mu.Unlock()
	writeJSON(w, http.StatusOK, s)
}

func (g *gateway) handleLetters(w http.ResponseWriter, _ *http.Request) {
	g.mu.Lock()
	out := append([]letter{}, g.letters...)
	g.mu.Unlock()
	writeJSON(w, http.StatusOK, out)
}

func (g *gateway) handleReset(w http.ResponseWriter, _ *http.Request) {
	g.mu.Lock()
	// Принятые письма остаются: отправленное письмо не отзывается,
	// и сверка сопоставляет письма со всеми событиями топика.
	g.mode = mode{}
	g.stats = stats{}
	g.inFlight = 0
	g.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]string{"status": "сброшено"})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
