.PHONY: build test race lint up down emit verify lag topic dlq groups gateway-mode gateway-stats logs clean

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

# Останавливает систему и удаляет топики, смещения группы, отметки в Redis
# и письма шлюза.
down:
	docker compose down -v

# Записывает события в топик:
#   make emit EMIT='{"count":100,"accounts":5,"duplicates":10,"invalid":3,"blocked":2}'
EMIT ?= {"count":10,"accounts":3}
emit:
	@curl -sS -X POST localhost:8091/emit -H 'Content-Type: application/json' -d '$(EMIT)'

# Отчёт сверки: события против писем и топика недоставленных.
verify:
	@curl -sS localhost:8090/report

# Счётчики и отставание отправщика.
lag:
	@curl -sS localhost:8080/stats

# Сообщения топика событий.
topic:
	@curl -sS localhost:8090/topic

# Сообщения топика недоставленных с причинами.
dlq:
	@curl -sS localhost:8090/dlq

# Состояние группы по данным брокера: смещения и отставание по разделам.
groups:
	@docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
		--bootstrap-server localhost:9092 --describe --all-groups

# Задаёт возмущения шлюза:
#   make gateway-mode MODE='{"latency_ms":500}'
MODE ?= {}
gateway-mode:
	@curl -sS -X POST localhost:9090/admin/mode -H 'Content-Type: application/json' -d '$(MODE)'

gateway-stats:
	@curl -sS localhost:9090/admin/stats

logs:
	docker compose logs -f notifier

clean:
	go clean -testcache
