module notifier

go 1.27

require (
	// Клиент Redis для отметок об отправленных письмах. Подключён заранее:
	// go.sum готов, и сборка в контейнере не ищет зависимостей.
	github.com/redis/go-redis/v9 v9.23.0
	github.com/twmb/franz-go v1.22.1
	github.com/twmb/franz-go/pkg/kadm v1.19.0
)

require (
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/klauspost/compress v1.20.0 // indirect
	github.com/pierrec/lz4/v4 v4.1.30 // indirect
	github.com/twmb/franz-go/pkg/kmsg v1.14.0 // indirect
	go.uber.org/atomic v1.12.0 // indirect
	golang.org/x/sys v0.48.0 // indirect
)
