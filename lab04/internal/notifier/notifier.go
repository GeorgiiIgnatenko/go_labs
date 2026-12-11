package notifier

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"

	"notifier/internal/broker"
	"notifier/internal/config"
)

type Service struct {
	Cfg                             config.Config
	Consumer                        *kgo.Client
	DLQ                             *broker.Producer
	Redis                           *redis.Client
	sent, duplicates, retries, dead atomic.Int64
}
type letter struct {
	Charge  string `json:"charge_id"`
	Account string `json:"account_id"`
	Amount  int64  `json:"amount"`
}

func (s *Service) send(ctx context.Context, body []byte) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.Cfg.Gateway+"/send", bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() { _ = res.Body.Close() }()
	_, _ = io.Copy(io.Discard, res.Body)
	return res.StatusCode, nil
}

func (s *Service) handle(stop context.Context, r *kgo.Record) bool {
	start := time.Now()
	var event letter
	reason := ""
	if json.Unmarshal(r.Value, &event) != nil || event.Charge == "" || event.Account == "" || event.Amount <= 0 {
		reason = "invalid"
	}
	body, _ := json.Marshal(event)
	key := "sent:" + event.Charge
	attempts := 0
	delay := s.Cfg.Base
	accepted := false
	for stop.Err() == nil {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(stop), s.Cfg.Timeout)
		result := ""
		var err error
		switch {
		case reason != "":
			err = s.DLQ.Publish(ctx, r.Key, r.Value, map[string]string{"reason": reason})
			if err == nil {
				s.dead.Add(1)
				result = "dlq"
			}
		case accepted:
			err = s.Redis.Set(ctx, key, "1", s.Cfg.TTL).Err()
			if err == nil {
				s.sent.Add(1)
				result = "sent"
			}
		default:
			var exists int64
			exists, err = s.Redis.Exists(ctx, key).Result()
			if err == nil && exists > 0 {
				s.duplicates.Add(1)
				result = "duplicate"
			}
			if err == nil && exists == 0 {
				if attempts > 0 {
					s.retries.Add(1)
				}
				attempts++
				var code int
				code, err = s.send(ctx, body)
				switch {
				case code == 202:
					accepted = true
					cancel()
					ctx, cancel = context.WithTimeout(context.WithoutCancel(stop), s.Cfg.Timeout)
					err = s.Redis.Set(ctx, key, "1", s.Cfg.TTL).Err()
					if err == nil {
						s.sent.Add(1)
						result = "sent"
					}
				case code >= 400 && code < 500 && code != 408 && code != 429:
					reason = "rejected"
					cancel()
					continue
				}
			}
		}
		cancel()
		if result != "" {
			attrs := []any{"partition", r.Partition, "offset", r.Offset, "attempts", attempts, "result", result, "duration_ms", time.Since(start).Milliseconds()}
			if reason != "invalid" {
				attrs = append(attrs, "charge_id", event.Charge)
			}
			slog.Info("processed", attrs...)
			return true
		}
		pause := min(s.Cfg.MaxDelay, delay+rand.N(delay/4+1))
		slog.Warn("temporary failure", "attempt", attempts, "pause", pause.String(), "error", err)
		delay = min(s.Cfg.MaxDelay, delay*2)
		select {
		case <-stop.Done():
			return false
		case <-time.After(pause):
		}
	}
	return false
}

func (s *Service) Run(ctx context.Context) error {
	defer s.Consumer.AllowRebalance()
	for ctx.Err() == nil {
		fetch := s.Consumer.PollRecords(ctx, s.Cfg.Workers*4)
		records := fetch.Records()
		groups := make(map[string][]int)
		for i, r := range records {
			groups[string(r.Key)] = append(groups[string(r.Key)], i)
		}
		done := make([]bool, len(records))
		var wg sync.WaitGroup
		slots := make(chan struct{}, s.Cfg.Workers)
		for _, indices := range groups {
			wg.Go(func() {
				slots <- struct{}{}
				defer func() { <-slots }()
				for _, i := range indices {
					if !s.handle(ctx, records[i]) {
						return
					}
					done[i] = true
				}
			})
		}
		wg.Wait()
		blocked := map[int32]bool{}
		var commit []*kgo.Record
		for i, r := range records {
			if !done[i] {
				blocked[r.Partition] = true
			}
			if !blocked[r.Partition] {
				commit = append(commit, r)
			}
		}
		if len(commit) > 0 {
			deadline, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.Cfg.Shutdown)
			err := s.Consumer.CommitRecords(deadline, commit...)
			cancel()
			if err != nil {
				return err
			}
		}
		s.Consumer.AllowRebalance()
	}
	return nil
}
func (s *Service) Stats(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	lag, err := broker.Lag(ctx, s.Consumer, s.Cfg.Group, s.Cfg.Topic)
	w.Header().Set("Content-Type", "application/json")
	if err != nil {
		w.WriteHeader(503)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": "lag unavailable"})
		return
	}
	var total int64
	for _, v := range lag {
		total += v
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"lag": lag, "lag_total": total, "duplicates": s.duplicates.Load(), "sent": s.sent.Load(), "retries": s.retries.Load(), "dlq": s.dead.Load()})
}
