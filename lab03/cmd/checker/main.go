// Команда checker — сверяющий подписчик. Дан готовым, менять нельзя.
//
// Читает топик с начала и складывает списания по счетам, учитывая каждый
// charge_id один раз. По запросу сравнивает результат с балансами в базе.
//
//	GET /report              таблица расхождений
//	GET /report?format=json  то же для автопроверок
//	GET /topic               все сообщения топика, включая повторы
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "checker:", err)
		os.Exit(1)
	}
}

func run() error {
	addr := env("HTTP_ADDR", ":8090")
	topic := env("KAFKA_TOPIC", "charges")
	dsn := os.Getenv("DATABASE_URL")
	brokers := os.Getenv("KAFKA_BROKERS")
	if dsn == "" || brokers == "" {
		return errors.New("нужны DATABASE_URL и KAFKA_BROKERS")
	}
	initial, err := strconv.ParseInt(env("INITIAL_BALANCE", "100000"), 10, 64)
	if err != nil {
		return fmt.Errorf("INITIAL_BALANCE: %w", err)
	}

	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return fmt.Errorf("база: %w", err)
	}
	defer pool.Close()

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(brokers, ",")...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.AllowAutoTopicCreation(),
		kgo.FetchMaxWait(500*time.Millisecond),
	)
	if err != nil {
		return fmt.Errorf("брокер: %w", err)
	}
	defer cl.Close()

	c := &checker{
		topic:    topic,
		initial:  initial,
		pool:     pool,
		admin:    kadm.NewClient(cl),
		charges:  map[string]event{},
		sums:     map[string]int64{},
		consumed: map[int32]int64{},
	}
	go c.consume(ctx, cl, log)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /report", c.handleReport)
	mux.HandleFunc("GET /topic", c.handleTopic)
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	go func() {
		<-ctx.Done()
		shCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(shCtx)
	}()

	log.Info("сверяющий подписчик запущен", "addr", addr, "topic", topic)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

type event struct {
	ChargeID  string `json:"charge_id"`
	AccountID string `json:"account_id"`
	Amount    int64  `json:"amount"`
	CreatedAt string `json:"created_at"`
}

type message struct {
	Partition int32
	Offset    int64
	Key       string
	Value     string
}

type checker struct {
	topic   string
	initial int64
	pool    *pgxpool.Pool
	admin   *kadm.Client

	mu        sync.Mutex
	messages  []message
	charges   map[string]event // первое событие с данным charge_id
	sums      map[string]int64 // сумма списаний по счёту без повторов
	repeats   int              // повторы того же события
	conflicts []string         // тот же charge_id с другим содержимым
	invalid   []string         // сообщения, которые не разбираются
	consumed  map[int32]int64  // следующее непрочитанное смещение по разделам
}

func (c *checker) consume(ctx context.Context, cl *kgo.Client, log *slog.Logger) {
	for {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return
		}
		fetches.EachError(func(t string, p int32, err error) {
			log.Warn("ошибка чтения топика", "topic", t, "partition", p, "error", err.Error())
		})
		fetches.EachRecord(c.apply)
	}
}

func (c *checker) apply(r *kgo.Record) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.consumed[r.Partition] = r.Offset + 1
	c.messages = append(c.messages, message{r.Partition, r.Offset, string(r.Key), string(r.Value)})
	where := fmt.Sprintf("раздел %d, смещение %d", r.Partition, r.Offset)

	var e event
	if err := json.Unmarshal(r.Value, &e); err != nil {
		c.invalid = append(c.invalid, where+": тело не разбирается как JSON")
		return
	}
	switch {
	case e.ChargeID == "" || e.AccountID == "":
		c.invalid = append(c.invalid, where+": пустой charge_id или account_id")
		return
	case e.Amount <= 0:
		c.invalid = append(c.invalid, where+": amount не положителен")
		return
	case string(r.Key) != e.AccountID:
		c.invalid = append(c.invalid, where+": ключ сообщения не совпадает с account_id")
		return
	}

	if first, seen := c.charges[e.ChargeID]; seen {
		if first == e {
			c.repeats++
		} else {
			c.conflicts = append(c.conflicts, where+": "+e.ChargeID+" уже приходил с другим содержимым")
		}
		return
	}
	c.charges[e.ChargeID] = e
	c.sums[e.AccountID] += e.Amount
}

// caughtUp ждёт, пока прочитано всё, что было в топике на момент вызова.
// Без этого отчёт отставал бы от топика на время чтения.
func (c *checker) caughtUp(ctx context.Context) error {
	ends, err := c.admin.ListEndOffsets(ctx, c.topic)
	if err != nil {
		return err
	}
	want := map[int32]int64{}
	ends.Each(func(o kadm.ListedOffset) {
		if o.Err == nil {
			want[o.Partition] = o.Offset
		}
	})
	for {
		c.mu.Lock()
		done := true
		for p, end := range want {
			if c.consumed[p] < end {
				done = false
			}
		}
		c.mu.Unlock()
		if done {
			return nil
		}
		select {
		case <-ctx.Done():
			return errors.New("не удалось дочитать топик")
		case <-time.After(50 * time.Millisecond):
		}
	}
}

type accountRow struct {
	AccountID string `json:"account_id"`
	EventsSum int64  `json:"events_sum"`
	Balance   *int64 `json:"balance"` // nil — счёта нет в базе
	Diff      int64  `json:"diff"`    // списано в базе минус списано по событиям
}

type report struct {
	Accounts   []accountRow `json:"accounts"`
	Messages   int          `json:"messages"`
	Charges    int          `json:"charges"`
	Repeats    int          `json:"repeats"`
	Conflicts  []string     `json:"conflicts"`
	Invalid    []string     `json:"invalid"`
	Consistent bool         `json:"consistent"`
}

func (c *checker) build(ctx context.Context) (report, error) {
	balances := map[string]int64{}
	rows, err := c.pool.Query(ctx, "SELECT id, balance FROM accounts")
	if err != nil {
		return report{}, fmt.Errorf("чтение балансов (выполнен ли make migrate?): %w", err)
	}
	for rows.Next() {
		var id string
		var b int64
		if err := rows.Scan(&id, &b); err != nil {
			return report{}, err
		}
		balances[id] = b
	}
	if err := rows.Err(); err != nil {
		return report{}, err
	}

	if err := c.caughtUp(ctx); err != nil {
		return report{}, err
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	ids := map[string]bool{}
	for id := range balances {
		ids[id] = true
	}
	for id := range c.sums {
		ids[id] = true
	}

	r := report{
		Messages:  len(c.messages),
		Charges:   len(c.charges),
		Repeats:   c.repeats,
		Conflicts: append([]string{}, c.conflicts...),
		Invalid:   append([]string{}, c.invalid...),
	}
	r.Consistent = len(r.Conflicts) == 0 && len(r.Invalid) == 0
	for id := range ids {
		row := accountRow{AccountID: id, EventsSum: c.sums[id]}
		if b, ok := balances[id]; ok {
			row.Balance = &b
			row.Diff = (c.initial - b) - row.EventsSum
		} else {
			row.Diff = -row.EventsSum
		}
		if row.Diff != 0 || row.Balance == nil {
			r.Consistent = false
		}
		r.Accounts = append(r.Accounts, row)
	}
	sort.Slice(r.Accounts, func(i, j int) bool { return r.Accounts[i].AccountID < r.Accounts[j].AccountID })
	return r, nil
}

func (c *checker) handleReport(w http.ResponseWriter, req *http.Request) {
	ctx, cancel := context.WithTimeout(req.Context(), 5*time.Second)
	defer cancel()

	r, err := c.build(ctx)
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}

	if req.URL.Query().Get("format") == "json" {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(r)
		return
	}

	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	tw := tabwriter.NewWriter(w, 0, 0, 3, ' ', tabwriter.AlignRight)
	_, _ = fmt.Fprintln(tw, "счёт\tсписано по событиям\tбаланс\tрасхождение\t")
	for _, a := range r.Accounts {
		bal := "нет в базе"
		if a.Balance != nil {
			bal = strconv.FormatInt(*a.Balance, 10)
		}
		_, _ = fmt.Fprintf(tw, "%s\t%d\t%s\t%d\t\n", a.AccountID, a.EventsSum, bal, a.Diff)
	}
	_ = tw.Flush()

	_, _ = fmt.Fprintf(w, "\nрасхождение = списано в базе − списано по событиям\n")
	_, _ = fmt.Fprintf(w, "сообщений в топике: %d, различных charge_id: %d, повторов: %d\n",
		r.Messages, r.Charges, r.Repeats)
	for _, s := range r.Conflicts {
		_, _ = fmt.Fprintln(w, "конфликт:", s)
	}
	for _, s := range r.Invalid {
		_, _ = fmt.Fprintln(w, "негодное сообщение:", s)
	}
	if r.Consistent {
		_, _ = fmt.Fprintln(w, "расхождений нет")
	} else {
		_, _ = fmt.Fprintln(w, "есть расхождения; списание, которое релей ещё не отправил, тоже видно как расхождение")
	}
}

func (c *checker) handleTopic(w http.ResponseWriter, req *http.Request) {
	ctx, cancel := context.WithTimeout(req.Context(), 5*time.Second)
	defer cancel()
	if err := c.caughtUp(ctx); err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}

	c.mu.Lock()
	msgs := append([]message{}, c.messages...)
	c.mu.Unlock()

	sort.Slice(msgs, func(i, j int) bool {
		if msgs[i].Partition != msgs[j].Partition {
			return msgs[i].Partition < msgs[j].Partition
		}
		return msgs[i].Offset < msgs[j].Offset
	})
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	for _, m := range msgs {
		_, _ = fmt.Fprintf(w, "раздел %d  смещение %-4d  ключ %-8s  %s\n", m.Partition, m.Offset, m.Key, m.Value)
	}
	_, _ = fmt.Fprintf(w, "всего сообщений: %d\n", len(msgs))
}

func env(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}
