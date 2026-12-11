# Поиск неисправности в расчёте заказа

## Когда включена

Контроллер вернул `started_at=2026-12-11T08:41:31Z`.

## Симптом

На панели генератора медиана времени ответа составила 38 мс, а p99 — 1,60 с. Оба значения получены по гистограмме за минуту. Запрос для p99:

```promql
histogram_quantile(0.99, sum by (le) (rate(load_request_duration_seconds_bucket[1m])))
```

## Звено

```promql
histogram_quantile(0.99, sum by (job,route,le) (rate(http_server_request_duration_seconds_bucket[1m])))
```

| Сервис | Маршрут | p99 |
|---|---|---:|
| stock | GET /stock/{sku} | 1,53 с |
| pricing | GET /quotes/{sku} | 1,57 с |
| shop | GET /quote | 1,47 с |
| pricing | GET /prices/{sku} | 10 мс |

Расчёт заказа обращается к складу. Чтение цены товара проходит только через витрину и сервис цен. Для обращений pricing к stock без ответа запрос ниже показал 0,154 попытки в секунду.

```promql
sum by (job,peer,code) (rate(http_client_request_duration_seconds_count[1m]))
```

## Запрос, на котором она видна

Товар `sku-028`, город `ekb`. Записи трёх сервисов с идентификатором `1d681e0f497b7f107bbce52c0249a0c6` в порядке времени:

```jsonl
{"time":"2026-12-11T08:41:35.193631414Z","level":"INFO","msg":"call","request_id":"1d681e0f497b7f107bbce52c0249a0c6","peer":"stock","duration_ms":1000,"error":"context deadline exceeded"}
{"time":"2026-12-11T08:41:35.193654855Z","level":"INFO","msg":"request","request_id":"1d681e0f497b7f107bbce52c0249a0c6","method":"GET","route":"GET /stock/{sku}","status":200,"duration_ms":1000}
{"time":"2026-12-11T08:41:35.294303455Z","level":"INFO","msg":"request","request_id":"1d681e0f497b7f107bbce52c0249a0c6","method":"GET","route":"GET /stock/{sku}","status":200,"duration_ms":49,"sku":"sku-028","city":"ekb"}
{"time":"2026-12-11T08:41:35.294511537Z","level":"INFO","msg":"call","request_id":"1d681e0f497b7f107bbce52c0249a0c6","peer":"stock","duration_ms":49,"status":200}
{"time":"2026-12-11T08:41:35.294630118Z","level":"INFO","msg":"request","request_id":"1d681e0f497b7f107bbce52c0249a0c6","method":"GET","route":"GET /quotes/{sku}","status":200,"duration_ms":1101}
{"time":"2026-12-11T08:41:35.294780602Z","level":"INFO","msg":"call","request_id":"1d681e0f497b7f107bbce52c0249a0c6","peer":"pricing","duration_ms":1102,"status":200}
{"time":"2026-12-11T08:41:35.294853191Z","level":"INFO","msg":"request","request_id":"1d681e0f497b7f107bbce52c0249a0c6","method":"GET","route":"GET /quote","status":200,"duration_ms":1102,"sku":"sku-028","city":"ekb"}
```

## Что происходит

Первая попытка pricing дождалась своего таймаута в 1000 мс. После паузы сервис повторил обращение с тем же идентификатором. Склад ответил за 49 мс, и покупатель получил HTTP 200 через 1102 мс. Редкие медленные обращения поднимают p99, хотя большинство запросов укладывается в десятки миллисекунд. Значения перцентилей приблизительны, поскольку Prometheus рассчитывает их по корзинам гистограммы.

## Проверка

`make incident-reveal` вернул `stock-tail`: склад добавлял 1,5 с к 3 % запросов. Это совпало с локализацией по метрикам и объясняет отмену первой попытки по секундному таймауту.
