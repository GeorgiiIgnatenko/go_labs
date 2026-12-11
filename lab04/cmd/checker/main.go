// Команда checker — сверка. Дана готовой, менять нельзя.
//
// Читает топик событий и топик недоставленных с начала, запрашивает у шлюза
// принятые письма и сопоставляет одно с другим.
//
//	GET /report              отчёт
//	GET /report?format=json  то же для автопроверок
//	GET /topic               сообщения топика событий
//	GET /dlq                 сообщения топика недоставленных с причинами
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
	"strings"
	"sync"
	"syscall"
	"time"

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
	dlq := env("DLQ_TOPIC", "charges.dlq")
	gateway := env("GATEWAY_URL", "http://gateway:9090")
	brokers := os.Getenv("KAFKA_BROKERS")
	if brokers == "" {
		return errors.New("нужен KAFKA_BROKERS")
	}

	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(brokers, ",")...),
		kgo.ConsumeTopics(topic, dlq),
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
		dlq:      dlq,
		gateway:  strings.TrimRight(gateway, "/"),
		admin:    kadm.NewClient(cl),
		http:     &http.Client{Timeout: 3 * time.Second},
		consumed: map[string]map[int32]int64{topic: {}, dlq: {}},
	}
	go c.consume(ctx, cl, log)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /report", c.handleReport)
	mux.HandleFunc("GET /topic", c.handleTopic)
	mux.HandleFunc("GET /dlq", c.handleDLQ)
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	go func() {
		<-ctx.Done()
		shCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(shCtx)
	}()

	log.Info("сверка запущена", "addr", addr, "topic", topic, "dlq", dlq)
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

// valid повторяет проверку полей из задания.
func (e event) valid() bool {
	return e.ChargeID != "" && e.AccountID != "" && e.Amount > 0
}

type message struct {
	Partition int32  `json:"partition"`
	Offset    int64  `json:"offset"`
	Key       string `json:"key"`
	Value     string `json:"value"`
	Reason    string `json:"reason,omitempty"` // только для недоставленных
}

type letter struct {
	N         int    `json:"n"`
	ChargeID  string `json:"charge_id"`
	AccountID string `json:"account_id"`
	Amount    int64  `json:"amount"`
}

type checker struct {
	topic, dlq, gateway string
	admin               *kadm.Client
	http                *http.Client

	mu       sync.Mutex
	events   []message                  // топик событий в порядке чтения
	dead     []message                  // топик недоставленных
	consumed map[string]map[int32]int64 // следующее непрочитанное смещение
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
		fetches.EachRecord(func(r *kgo.Record) {
			m := message{Partition: r.Partition, Offset: r.Offset, Key: string(r.Key), Value: string(r.Value)}
			c.mu.Lock()
			defer c.mu.Unlock()
			c.consumed[r.Topic][r.Partition] = r.Offset + 1
			if r.Topic == c.topic {
				c.events = append(c.events, m)
				return
			}
			for _, h := range r.Headers {
				if h.Key == "reason" {
					m.Reason = string(h.Value)
				}
			}
			c.dead = append(c.dead, m)
		})
	}
}

// caughtUp ждёт, пока прочитано всё, что было в обоих топиках на момент вызова.
func (c *checker) caughtUp(ctx context.Context) error {
	ends, err := c.admin.ListEndOffsets(ctx, c.topic, c.dlq)
	if err != nil {
		return err
	}
	type tp struct {
		t string
		p int32
	}
	want := map[tp]int64{}
	ends.Each(func(o kadm.ListedOffset) {
		if o.Err == nil {
			want[tp{o.Topic, o.Partition}] = o.Offset
		}
	})
	for {
		c.mu.Lock()
		done := true
		for k, end := range want {
			if c.consumed[k.t][k.p] < end {
				done = false
			}
		}
		c.mu.Unlock()
		if done {
			return nil
		}
		select {
		case <-ctx.Done():
			return errors.New("не удалось дочитать топики")
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func (c *checker) letters(ctx context.Context) ([]letter, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.gateway+"/admin/letters", nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("шлюз недоступен: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	var out []letter
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("ответ шлюза не разбирается: %w", err)
	}
	return out, nil
}

type report struct {
	Messages  int `json:"messages"`  // сообщений в топике событий
	Events    int `json:"events"`    // различных корректных событий
	Repeats   int `json:"repeats"`   // повторов корректных событий
	Invalid   int `json:"invalid"`   // некорректных сообщений
	Letters   int `json:"letters"`   // писем, принятых шлюзом
	DeadTotal int `json:"dlq_total"` // сообщений в топике недоставленных

	DeadByReason map[string]int `json:"dlq_by_reason"`

	Pending         []string `json:"pending"`           // событие без письма и не в недоставленных
	InvalidNotDead  []string `json:"invalid_not_dead"`  // некорректное сообщение не в недоставленных
	DuplicateLetter []string `json:"duplicate_letters"` // больше одного письма на событие
	OutOfOrder      []string `json:"out_of_order"`      // письма счёта не в порядке событий
	UnknownLetters  []string `json:"unknown_letters"`   // письмо без события в топике
	BadDead         []string `json:"bad_dlq"`           // недоставленное без причины, с неизвестной причиной или без исходного сообщения
	SentAndDead     []string `json:"sent_and_dead"`     // событие и с письмом, и в недоставленных

	Consistent bool `json:"consistent"`
}

var reasons = map[string]bool{"invalid": true, "rejected": true}

func (c *checker) build(ctx context.Context) (report, error) {
	if err := c.caughtUp(ctx); err != nil {
		return report{}, err
	}
	letters, err := c.letters(ctx)
	if err != nil {
		return report{}, err
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	r := report{
		Messages: len(c.events), Letters: len(letters), DeadTotal: len(c.dead),
		DeadByReason: map[string]int{},
		// Пустые списки отдаются в JSON как [], а не null.
		Pending: []string{}, InvalidNotDead: []string{}, DuplicateLetter: []string{},
		OutOfOrder: []string{}, UnknownLetters: []string{}, BadDead: []string{}, SentAndDead: []string{},
	}

	// Топик событий: первое появление каждого charge_id и его место в разделе.
	type first struct {
		e      event
		order  int // номер в порядке чтения; внутри раздела совпадает с порядком смещений
		part   int32
		offset int64
	}
	firsts := map[string]first{}
	var ids []string
	invalid := map[string]int{} // тело некорректного сообщения → сколько раз встретилось
	invalidKnown := map[string]bool{}
	var invalidWhere []string
	for i, m := range c.events {
		var e event
		if err := json.Unmarshal([]byte(m.Value), &e); err != nil || !e.valid() {
			r.Invalid++
			invalid[m.Value]++
			invalidKnown[m.Value] = true
			invalidWhere = append(invalidWhere, fmt.Sprintf("раздел %d, смещение %d", m.Partition, m.Offset))
			continue
		}
		if _, seen := firsts[e.ChargeID]; seen {
			r.Repeats++
			continue
		}
		firsts[e.ChargeID] = first{e, i, m.Partition, m.Offset}
		ids = append(ids, e.ChargeID)
	}
	r.Events = len(firsts)

	// Топик недоставленных.
	deadEvents := map[string]string{} // charge_id → причина
	for _, m := range c.dead {
		where := fmt.Sprintf("раздел %d, смещение %d", m.Partition, m.Offset)
		r.DeadByReason[m.Reason]++
		if !reasons[m.Reason] {
			r.BadDead = append(r.BadDead, where+": причина "+quote(m.Reason)+" не из задания")
			continue
		}
		var e event
		if err := json.Unmarshal([]byte(m.Value), &e); err != nil || !e.valid() {
			if !invalidKnown[m.Value] {
				r.BadDead = append(r.BadDead, where+": такого сообщения нет в топике событий")
				continue
			}
			if invalid[m.Value] == 0 {
				// Повторная публикация в недоставленные после перезапуска отправщика.
				continue
			}
			if m.Reason != "invalid" {
				r.BadDead = append(r.BadDead, where+": некорректное сообщение с причиной "+m.Reason)
			}
			invalid[m.Value]--
			continue
		}
		if _, ok := firsts[e.ChargeID]; !ok {
			r.BadDead = append(r.BadDead, where+": события "+e.ChargeID+" нет в топике событий")
			continue
		}
		if m.Reason == "invalid" {
			r.BadDead = append(r.BadDead, where+": корректное событие "+e.ChargeID+" с причиной invalid")
		}
		deadEvents[e.ChargeID] = m.Reason
	}
	left := 0
	for _, n := range invalid {
		left += n
	}
	if left > 0 {
		// Каких именно сообщений не хватает, по телу не определить, если
		// тела совпадают; перечисляются все некорректные.
		r.InvalidNotDead = append(r.InvalidNotDead,
			fmt.Sprintf("в недоставленных не хватает %d из %d: %s", left, r.Invalid, strings.Join(invalidWhere, "; ")))
	}

	// Письма.
	perCharge := map[string]int{}
	lastOrder := map[string]int{} // счёт → место последнего события, по которому ушло письмо
	for _, l := range letters {
		f, ok := firsts[l.ChargeID]
		if !ok {
			r.UnknownLetters = append(r.UnknownLetters, fmt.Sprintf("письмо %d: события %s нет в топике", l.N, l.ChargeID))
			continue
		}
		perCharge[l.ChargeID]++
		if perCharge[l.ChargeID] > 1 {
			r.DuplicateLetter = append(r.DuplicateLetter, fmt.Sprintf("письмо %d: %s уже отправлено", l.N, l.ChargeID))
			continue
		}
		if last, seen := lastOrder[f.e.AccountID]; seen && f.order < last {
			r.OutOfOrder = append(r.OutOfOrder,
				fmt.Sprintf("письмо %d: %s (счёт %s, смещение %d) ушло после более позднего события",
					l.N, l.ChargeID, f.e.AccountID, f.offset))
			continue
		}
		lastOrder[f.e.AccountID] = f.order
	}

	for _, id := range ids {
		_, dead := deadEvents[id]
		sent := perCharge[id] > 0
		f := firsts[id]
		switch {
		case !sent && !dead:
			r.Pending = append(r.Pending, fmt.Sprintf("%s (раздел %d, смещение %d)", id, f.part, f.offset))
		case sent && dead:
			r.SentAndDead = append(r.SentAndDead, fmt.Sprintf("%s: причина %s", id, deadEvents[id]))
		}
	}

	r.Consistent = len(r.Pending) == 0 && len(r.InvalidNotDead) == 0 && len(r.DuplicateLetter) == 0 &&
		len(r.OutOfOrder) == 0 && len(r.UnknownLetters) == 0 && len(r.BadDead) == 0 && len(r.SentAndDead) == 0
	return r, nil
}

func quote(s string) string {
	if s == "" {
		return "не указана"
	}
	return "«" + s + "»"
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
	p := func(format string, a ...any) { _, _ = fmt.Fprintf(w, format, a...) }

	p("сообщений в топике событий      %6d\n", r.Messages)
	p("  различных корректных событий  %6d\n", r.Events)
	p("  повторов                      %6d\n", r.Repeats)
	p("  некорректных                  %6d\n", r.Invalid)
	p("писем принято шлюзом            %6d\n", r.Letters)
	p("сообщений в недоставленных      %6d\n", r.DeadTotal)
	var rs []string
	for reason := range r.DeadByReason {
		rs = append(rs, reason)
	}
	sort.Strings(rs)
	for _, reason := range rs {
		name := reason
		if name == "" {
			name = "(без причины)"
		}
		p("  %-30s%6d\n", name, r.DeadByReason[reason])
	}
	p("\n")

	section := func(title string, items []string) {
		p("%-48s%6d\n", title, len(items))
		for i, s := range items {
			if i == 10 {
				p("    … и ещё %d\n", len(items)-10)
				break
			}
			p("    %s\n", s)
		}
	}
	section("событий без письма и не в недоставленных", r.Pending)
	section("некорректных сообщений не в недоставленных", r.InvalidNotDead)
	section("повторных писем", r.DuplicateLetter)
	section("писем не в порядке событий счёта", r.OutOfOrder)
	section("писем без события в топике", r.UnknownLetters)
	section("негодных сообщений в недоставленных", r.BadDead)
	section("событий и с письмом, и в недоставленных", r.SentAndDead)
	p("\n")

	if r.Consistent {
		p("расхождений нет\n")
	} else {
		p("ЕСТЬ РАСХОЖДЕНИЯ\n")
		p("событие, которое отправщик ещё не обработал, видно как «без письма»;\n")
		p("повторное письмо бывает после KILL отправщика и при потерянном ответе шлюза\n")
	}
}

func (c *checker) handleTopic(w http.ResponseWriter, req *http.Request) {
	c.dump(w, req, func() []message { return c.events })
}

func (c *checker) handleDLQ(w http.ResponseWriter, req *http.Request) {
	c.dump(w, req, func() []message { return c.dead })
}

func (c *checker) dump(w http.ResponseWriter, req *http.Request, pick func() []message) {
	ctx, cancel := context.WithTimeout(req.Context(), 5*time.Second)
	defer cancel()
	if err := c.caughtUp(ctx); err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	c.mu.Lock()
	msgs := append([]message{}, pick()...)
	c.mu.Unlock()
	sort.SliceStable(msgs, func(i, j int) bool {
		if msgs[i].Partition != msgs[j].Partition {
			return msgs[i].Partition < msgs[j].Partition
		}
		return msgs[i].Offset < msgs[j].Offset
	})

	if req.URL.Query().Get("format") == "json" {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(msgs)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	for _, m := range msgs {
		reason := ""
		if m.Reason != "" {
			reason = "  причина=" + m.Reason
		}
		_, _ = fmt.Fprintf(w, "раздел %d  смещение %-5d ключ=%-10s%s  %s\n", m.Partition, m.Offset, m.Key, reason, m.Value)
	}
	_, _ = fmt.Fprintf(w, "всего: %d\n", len(msgs))
}

func env(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}
