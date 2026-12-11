# Образ трёх сервисов цепочки. Какой из них запустить, задаёт entrypoint
# в docker-compose.yml.
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /out/shop ./cmd/shop \
 && CGO_ENABLED=0 go build -o /out/pricing ./cmd/pricing \
 && CGO_ENABLED=0 go build -o /out/stock ./cmd/stock

FROM alpine:3.21
COPY --from=build /out/shop /out/pricing /out/stock /
