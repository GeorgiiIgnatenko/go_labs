FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /out/notifier ./cmd/notifier

FROM alpine:3.21
COPY --from=build /out/notifier /notifier
EXPOSE 8080
ENTRYPOINT ["/notifier"]
