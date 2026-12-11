// Команда generator — источник событий о списаниях. Дан готовым, менять незачем.
//
//	POST /emit  записать события в топик
//
// Тело запроса — JSON, все поля необязательны:
//
//	{"count": 100, "accounts": 5, "duplicates": 0, "invalid": 0, "blocked": 0}
//
// count — корректных событий по счетам acc-1 … acc-N; duplicates — сколько
// из них записать дважды, байт в байт; invalid — сообщений, которые
// не разбираются или не проходят проверку полей; blocked — корректных событий
// по счёту blocked-1, письма которому шлюз отвергает.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	mrand "math/rand/v2"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "generator:", err)
		os.Exit(1)
	}
}

func run() error {
	addr := env("HTTP_ADDR", ":8091")
	topic := env("KAFKA_TOPIC", "charges")
	brokers := os.Getenv("KAFKA_BROKERS")
	if brokers == "" {
		return errors.New("нужен KAFKA_BROKERS")
	}

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(brokers, ",")...),
		kgo.DefaultProduceTopic(topic),
		kgo.AllowAutoTopicCreation(),
		kgo.RequiredAcks(kgo.AllISRAcks()),
	)
	if err != nil {
		return fmt.Errorf("брокер: %w", err)
	}
	defer cl.Close()

	mux := http.NewServeMux()
	mux.HandleFunc("POST /emit", func(w http.ResponseWriter, r *http.Request) { handleEmit(w, r, cl) })

	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	log.Info("генератор запущен", "addr", addr, "topic", topic)
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

type emitRequest struct {
	Count      int `json:"count"`
	Accounts   int `json:"accounts"`
	Duplicates int `json:"duplicates"`
	Invalid    int `json:"invalid"`
	Blocked    int `json:"blocked"`
}

type event struct {
	ChargeID  string `json:"charge_id"`
	AccountID string `json:"account_id"`
	Amount    int64  `json:"amount"`
	CreatedAt string `json:"created_at"`
}

func handleEmit(w http.ResponseWriter, r *http.Request, cl *kgo.Client) {
	req := emitRequest{Count: 10, Accounts: 3}
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	// Пустое тело — значения по умолчанию.
	if err := dec.Decode(&req); err != nil && !errors.Is(err, io.EOF) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "запрос не разбирается: " + err.Error()})
		return
	}
	if req.Count < 0 || req.Accounts < 1 || req.Duplicates < 0 || req.Duplicates > req.Count ||
		req.Invalid < 0 || req.Blocked < 0 || req.Count+req.Invalid+req.Blocked > 100000 {
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": "count ≥ 0, accounts ≥ 1, 0 ≤ duplicates ≤ count, invalid ≥ 0, blocked ≥ 0, всего не больше 100000"})
		return
	}

	var recs []*kgo.Record
	for i := range req.Count {
		acc := fmt.Sprintf("acc-%d", i%req.Accounts+1)
		rec := record(acc, newEvent(acc))
		recs = append(recs, rec)
		if i < req.Duplicates {
			// Повтор — та же запись ещё раз, как после повторной публикации релеем.
			recs = append(recs, &kgo.Record{Key: rec.Key, Value: rec.Value})
		}
	}
	for range req.Blocked {
		recs = append(recs, record("blocked-1", newEvent("blocked-1")))
	}
	for i := range req.Invalid {
		recs = append(recs, invalidRecord(i))
	}

	// Некорректные и отклоняемые сообщения расходятся по потоку, а порядок
	// корректных событий одного счёта сохраняется: перестановка меняет
	// местами только записи с разными ключами.
	shuffleKeepingKeyOrder(recs)

	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	if err := cl.ProduceSync(ctx, recs...).FirstErr(); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "запись в топик: " + err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]int{
		"messages":   len(recs),
		"events":     req.Count,
		"duplicates": req.Duplicates,
		"invalid":    req.Invalid,
		"blocked":    req.Blocked,
	})
}

func newEvent(account string) event {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return event{
		ChargeID:  "chg_" + hex.EncodeToString(b),
		AccountID: account,
		Amount:    int64(100 + mrand.IntN(9900)),
		CreatedAt: time.Now().UTC().Format(time.RFC3339Nano),
	}
}

func record(key string, e event) *kgo.Record {
	v, _ := json.Marshal(e)
	return &kgo.Record{Key: []byte(key), Value: v}
}

// invalidRecord возвращает сообщение одного из четырёх негодных видов.
func invalidRecord(i int) *kgo.Record {
	key := []byte(fmt.Sprintf("acc-%d", i%3+1))
	e := newEvent(string(key))
	switch i % 4 {
	case 0:
		return &kgo.Record{Key: key, Value: []byte("это не JSON")}
	case 1:
		e.ChargeID = ""
	case 2:
		e.Amount = 0
	case 3:
		e.AccountID = ""
	}
	v, _ := json.Marshal(e)
	return &kgo.Record{Key: key, Value: v}
}

// shuffleKeepingKeyOrder переставляет записи случайно, сохраняя взаимный
// порядок записей с одинаковым ключом.
func shuffleKeepingKeyOrder(recs []*kgo.Record) {
	byKey := map[string][]*kgo.Record{}
	keys := make([]string, len(recs))
	for i, r := range recs {
		k := string(r.Key)
		keys[i] = k
		byKey[k] = append(byKey[k], r)
	}
	mrand.Shuffle(len(keys), func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })
	for i, k := range keys {
		recs[i] = byKey[k][0]
		byKey[k] = byKey[k][1:]
	}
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
