.PHONY: build test race lint up down migrate verify topic psql logs clean

build:
	go build ./...

test:
	go test ./...

race:
	go test -race ./...

lint:
	golangci-lint run ./...

up:
	docker compose up --build -d

# Останавливает систему и удаляет данные базы и топика.
down:
	docker compose down -v

# Пересобирает образ с миграциями и применяет те, что ещё не применены.
migrate:
	docker compose run --rm --build migrate

# Отчёт сверяющего подписчика: суммы событий против балансов в базе.
verify:
	@curl -sS localhost:8090/report

# Все сообщения топика, включая повторы.
topic:
	@curl -sS localhost:8090/topic

psql:
	docker compose exec postgres psql -U billing billing

logs:
	docker compose logs -f billing

clean:
	go clean -testcache
