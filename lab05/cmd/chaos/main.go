// Команда chaos — контроллер возмущений. Хранит правила, по которым
// сервисы цепочки замедляются, отказывают и ограничивают обращения.
//
// Инструмент проверки и защиты: в пайплайне курса подменяется копией курса.
package main

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"sync"
	"time"

	"storefront/internal/faults"
)

// incident — неисправность, которую включает POST /incident.
type incident struct {
	ID          string        `json:"id"`
	Description string        `json:"description"`
	Rules       []faults.Rule `json:"-"`
}

var incidents = []incident{
	{
		ID:          "stock-slow",
		Description: "склад отвечает на 250 мс дольше на каждый запрос",
		Rules:       []faults.Rule{{Service: "stock", Side: "server", LatencyMS: 250}},
	},
	{
		ID:          "stock-tail",
		Description: "склад отвечает на 1,5 с дольше на 3 % запросов",
		Rules:       []faults.Rule{{Service: "stock", Side: "server", LatencyMS: 1500, Rate: 0.03}},
	},
	{
		ID:          "pricing-prices-slow",
		Description: "сервис цен отвечает на 300 мс дольше на GET /prices/{sku}; расчёт заказа не затронут",
		Rules:       []faults.Rule{{Service: "pricing", Side: "server", Path: "/prices/", LatencyMS: 300}},
	},
	{
		ID:          "stock-city-errors",
		Description: "склад отвечает 500 на каждый запрос с city=sochi",
		Rules: []faults.Rule{{Service: "stock", Side: "server",
			Query: map[string]string{"city": "sochi"}, ErrorRate: 1}},
	},
	{
		ID:          "pricing-pool",
		Description: "сервис цен обращается к складу не больше чем по одному соединению; обращения ждут очереди",
		Rules:       []faults.Rule{{Service: "pricing", Side: "client", Peer: "stock", Pool: 1}},
	},
	{
		ID:          "stock-flaky",
		Description: "склад отвечает 500 на 30 % запросов; сервис цен повторяет обращение, и до витрины доходит около 3 % отказов",
		Rules:       []faults.Rule{{Service: "stock", Side: "server", ErrorRate: 0.3}},
	},
}

type state struct {
	mu       sync.Mutex
	manual   []faults.Rule
	incident *incident
	started  time.Time
}

func (s *state) active() []faults.Rule {
	if s.incident != nil {
		return s.incident.Rules
	}
	return s.manual
}

func main() {
	addr := os.Getenv("HTTP_ADDR")
	if addr == "" {
		addr = ":9090"
	}
	st := &state{}
	mux := http.NewServeMux()

	// Правила для сервиса. Ответ закодирован, чтобы включённая неисправность
	// не читалась простым запросом.
	mux.HandleFunc("GET /v1/state", func(w http.ResponseWriter, r *http.Request) {
		service := r.URL.Query().Get("service")
		st.mu.Lock()
		var own []faults.Rule
		for _, rule := range st.active() {
			if rule.Service == service {
				own = append(own, rule)
			}
		}
		st.mu.Unlock()
		raw, _ := json.Marshal(own)
		writeJSON(w, http.StatusOK, map[string]string{"s": base64.StdEncoding.EncodeToString(raw)})
	})

	mux.HandleFunc("GET /rules", func(w http.ResponseWriter, r *http.Request) {
		st.mu.Lock()
		defer st.mu.Unlock()
		if st.incident != nil {
			writeJSON(w, http.StatusOK, map[string]any{
				"incident": "включена неисправность, правила скрыты",
				"since":    st.started.UTC().Format(time.RFC3339),
			})
			return
		}
		writeJSON(w, http.StatusOK, nonNil(st.manual))
	})

	mux.HandleFunc("PUT /rules", func(w http.ResponseWriter, r *http.Request) {
		var rules []faults.Rule
		if err := json.NewDecoder(r.Body).Decode(&rules); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "нужен JSON-массив правил: " + err.Error()})
			return
		}
		if err := validate(rules); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		st.mu.Lock()
		st.manual, st.incident = rules, nil
		st.mu.Unlock()
		log.Printf("chaos: правил: %d", len(rules))
		writeJSON(w, http.StatusOK, nonNil(rules))
	})

	mux.HandleFunc("DELETE /rules", func(w http.ResponseWriter, r *http.Request) {
		st.mu.Lock()
		st.manual, st.incident = nil, nil
		st.mu.Unlock()
		log.Printf("chaos: возмущения сняты")
		writeJSON(w, http.StatusOK, []faults.Rule{})
	})

	mux.HandleFunc("POST /incident", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID string `json:"id"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		pick := &incidents[rand.IntN(len(incidents))]
		if req.ID != "" {
			pick = nil
			for i := range incidents {
				if incidents[i].ID == req.ID {
					pick = &incidents[i]
				}
			}
			if pick == nil {
				writeJSON(w, http.StatusNotFound, map[string]string{"error": "нет такой неисправности"})
				return
			}
		}
		st.mu.Lock()
		st.incident, st.started = pick, time.Now()
		started := st.started
		st.mu.Unlock()
		log.Printf("chaos: включена неисправность")
		writeJSON(w, http.StatusOK, map[string]string{
			"started_at": started.UTC().Format(time.RFC3339),
			"message":    "неисправность включена; найдите её по логам и метрикам",
		})
	})

	mux.HandleFunc("GET /incident/reveal", func(w http.ResponseWriter, r *http.Request) {
		st.mu.Lock()
		defer st.mu.Unlock()
		if st.incident == nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "неисправность не включена"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{
			"id":          st.incident.ID,
			"description": st.incident.Description,
			"started_at":  st.started.UTC().Format(time.RFC3339),
		})
	})

	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	log.Printf("chaos: слушаю %s", addr)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}

func validate(rules []faults.Rule) error {
	for _, r := range rules {
		switch r.Service {
		case "shop", "pricing", "stock":
		default:
			return errors.New("service: shop, pricing или stock")
		}
		if r.Side != "server" && r.Side != "client" {
			return errors.New("side: server или client")
		}
		if r.Side == "server" && (r.Pool != 0 || r.Peer != "") {
			return errors.New("pool и peer — только для side client")
		}
		if r.LatencyMS < 0 || r.Pool < 0 || r.Rate < 0 || r.Rate > 1 || r.ErrorRate < 0 || r.ErrorRate > 1 {
			return errors.New("latency_ms и pool не меньше нуля, rate и error_rate от 0 до 1")
		}
	}
	return nil
}

func nonNil(rules []faults.Rule) []faults.Rule {
	if rules == nil {
		return []faults.Rule{}
	}
	return rules
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
