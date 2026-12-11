package billing

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"billing/internal/broker"
)

type message struct {
	id              int64
	charge, account string
	body            []byte
}

func Relay(ctx context.Context, stop <-chan struct{}, db *pgxpool.Pool, publisher *broker.Client, interval time.Duration, batch int) {
	attempts := make(map[string]int)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
		}
		select {
		case <-stop:
			return
		default:
		}
		err := func() error {
			rows, err := db.Query(ctx, "SELECT id,charge_id,account_id,payload FROM outbox WHERE NOT sent ORDER BY id LIMIT $1", batch)
			if err != nil {
				return err
			}
			events, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (message, error) {
				var m message
				err := row.Scan(&m.id, &m.charge, &m.account, &m.body)
				return m, err
			})
			if err != nil {
				return err
			}
			for _, m := range events {
				attempts[m.charge]++
				slog.Info("publishing", "charge_id", m.charge, "attempt", attempts[m.charge])
				send, cancel := context.WithTimeout(ctx, time.Second)
				err := publisher.Publish(send, m.account, m.body)
				cancel()
				if err != nil {
					return err
				}
				if _, err := db.Exec(ctx, "UPDATE outbox SET sent=true WHERE id=$1", m.id); err != nil {
					return err
				}
				delete(attempts, m.charge)
			}
			return nil
		}()
		if err != nil {
			slog.Warn("relay", "error", err)
		}
	}
}
