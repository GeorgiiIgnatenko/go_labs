// Команда migrate применяет миграции из каталога к базе. Дана готовой.
//
// Миграции — файлы *.sql, применяются в порядке имён, каждая в своей
// транзакции. Применённые записываются в таблицу schema_migrations вместе
// с контрольной суммой: повторный запуск пропускает их, а изменённый после
// применения файл останавливает работу с подсказкой.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
)

// Произвольное число: под этим ключом держится advisory-блокировка, чтобы
// два одновременных запуска не применяли одну миграцию дважды.
const lockKey = 3_000_001

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "migrate:", err)
		os.Exit(1)
	}
}

func run() error {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		return errors.New("не задан DATABASE_URL")
	}
	dir := os.Getenv("MIGRATIONS_DIR")
	if dir == "" {
		dir = "/migrations"
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	conn, err := connect(ctx, dsn)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close(context.Background()) }()

	if _, err := conn.Exec(ctx, "SELECT pg_advisory_lock($1)", lockKey); err != nil {
		return fmt.Errorf("блокировка: %w", err)
	}

	if _, err := conn.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
		name       text PRIMARY KEY,
		checksum   text NOT NULL,
		applied_at timestamptz NOT NULL DEFAULT now()
	)`); err != nil {
		return fmt.Errorf("таблица schema_migrations: %w", err)
	}

	files, err := filepath.Glob(filepath.Join(dir, "*.sql"))
	if err != nil {
		return err
	}
	if len(files) == 0 {
		return fmt.Errorf("в %s нет файлов *.sql", dir)
	}
	sort.Strings(files)

	for _, path := range files {
		if err := apply(ctx, conn, path); err != nil {
			return err
		}
	}
	return nil
}

// connect ждёт базу до срока ctx: при первом подъёме она принимает соединения
// не сразу.
func connect(ctx context.Context, dsn string) (*pgx.Conn, error) {
	for {
		conn, err := pgx.Connect(ctx, dsn)
		if err == nil {
			return conn, nil
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("подключение к базе: %w", err)
		case <-time.After(time.Second):
		}
	}
}

func apply(ctx context.Context, conn *pgx.Conn, path string) error {
	name := filepath.Base(path)
	body, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	sum := sha256.Sum256(body)
	checksum := hex.EncodeToString(sum[:])

	var applied string
	err = conn.QueryRow(ctx, "SELECT checksum FROM schema_migrations WHERE name = $1", name).Scan(&applied)
	switch {
	case err == nil && applied == checksum:
		fmt.Printf("  уже применена  %s\n", name)
		return nil
	case err == nil:
		return fmt.Errorf("%s изменена после применения; чтобы применить заново, "+
			"начните с чистой базы: make down && make up && make migrate", name)
	case !errors.Is(err, pgx.ErrNoRows):
		return fmt.Errorf("%s: %w", name, err)
	}

	tx, err := conn.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	// Простой протокол без параметров допускает несколько операторов в одном
	// вызове — файл миграции выполняется целиком.
	if _, err := tx.Exec(ctx, string(body)); err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	if _, err := tx.Exec(ctx,
		"INSERT INTO schema_migrations (name, checksum) VALUES ($1, $2)", name, checksum); err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	fmt.Printf("  применена      %s\n", name)
	return nil
}
