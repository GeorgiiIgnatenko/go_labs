package storage

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Store struct {
	DB  *pgxpool.Pool
	TTL time.Duration
}
type Charge struct {
	ID      string `json:"charge_id"`
	Account string `json:"account_id"`
	Amount  int64  `json:"amount"`
	Balance int64  `json:"balance"`
}

var ErrConflict = errors.New("key already used for another charge")
var ErrFunds = errors.New("insufficient funds")

func (s Store) Balance(ctx context.Context, account string) (int64, error) {
	var balance int64
	err := s.DB.QueryRow(ctx, "SELECT balance FROM accounts WHERE id=$1", account).Scan(&balance)
	return balance, err
}

func (s Store) Debit(ctx context.Context, key, account string, amount int64) (Charge, bool, error) {
	var charge Charge
	var replay bool
	err := pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", key); err != nil {
			return err
		}
		err := tx.QueryRow(ctx, `SELECT charge_id, account_id, amount, balance FROM charge_keys
WHERE key=$1 AND expires_at>clock_timestamp()`, key).Scan(&charge.ID, &charge.Account, &charge.Amount, &charge.Balance)
		if err == nil {
			if charge.Account != account || charge.Amount != amount {
				return ErrConflict
			}
			replay = true
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}

		charge.Account, charge.Amount = account, amount
		err = tx.QueryRow(ctx, `UPDATE accounts SET balance=balance-$2 WHERE id=$1 AND balance >= $2
RETURNING balance, 'chg_' || gen_random_uuid()::text`, account, amount).Scan(&charge.Balance, &charge.ID)
		if errors.Is(err, pgx.ErrNoRows) {
			var exists bool
			if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM accounts WHERE id=$1)", account).Scan(&exists); err != nil {
				return err
			}
			if exists {
				return ErrFunds
			}
		}
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO charge_keys (key,charge_id,account_id,amount,balance,expires_at)
VALUES ($1,$2,$3,$4,$5,clock_timestamp()+$6::double precision * interval '1 second')
ON CONFLICT (key) DO UPDATE SET charge_id=excluded.charge_id,account_id=excluded.account_id,
amount=excluded.amount,balance=excluded.balance,expires_at=excluded.expires_at`, key, charge.ID, account, amount, charge.Balance, s.TTL.Seconds())
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO outbox(charge_id,account_id,payload) VALUES($1,$2,
jsonb_build_object('charge_id',$1::text,'account_id',$2::text,'amount',$3::bigint,'created_at',clock_timestamp()))`, charge.ID, account, amount)
		return err
	})
	return charge, replay, err
}
