.PHONY: build test race lint up down logs quote trace metrics load fault faults calm incident incident-reveal dashboard clean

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

# Останавливает систему и удаляет контейнеры: логи, ряды Prometheus
# и правки дашборда, сделанные в интерфейсе Grafana, пропадают.
down:
	docker compose down -v

logs:
	docker compose logs -f shop pricing stock

# Один расчёт заказа с заданным идентификатором запроса:
#   make quote ID=demo-1 SKU=sku-007 CITY=sochi
ID ?= demo-1
SKU ?= sku-001
CITY ?= moscow
quote:
	@curl -sS -i 'localhost:8080/quote?sku=$(SKU)&qty=1&city=$(CITY)' \
		-H 'Authorization: Bearer demo-token' -H 'X-User-ID: u-00042' -H 'X-Request-ID: $(ID)'

# Записи логов трёх сервисов с заданным идентификатором запроса:
#   make trace ID=demo-1
trace:
	@docker compose logs --no-log-prefix --no-color shop pricing stock | grep -F '"request_id":"$(ID)"'

# Ряды http_* трёх сервисов.
metrics:
	@for p in 8080 8081 8082; do curl -sS localhost:$$p/metrics | grep '^http_'; done

# Частота запросов генератора нагрузки, в секунду:
#   make load RPS=50     # 0 — остановить
RPS ?= 20
load:
	@curl -sS -X POST localhost:8089/admin/rate -H 'Content-Type: application/json' -d '{"rps":$(RPS)}'

# Задаёт возмущения, заменяя прежние:
#   make fault RULES='[{"service":"stock","side":"server","latency_ms":300}]'
RULES ?= []
fault:
	@curl -sS -X PUT localhost:9095/rules -H 'Content-Type: application/json' -d '$(RULES)'

faults:
	@curl -sS localhost:9095/rules

calm:
	@curl -sS -X DELETE localhost:9095/rules

# Включает неисправность, выбранную случайно; какая — скрыто.
incident:
	@curl -sS -X POST localhost:9095/incident

incident-reveal:
	@curl -sS localhost:9095/incident/reveal

# Пересобирает Grafana с дашбордом из grafana/dashboards/lab05.json.
dashboard:
	docker compose up -d --build grafana

clean:
	go clean -testcache
