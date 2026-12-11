package obs

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var validID = regexp.MustCompile("^[A-Za-z0-9._-]{1,64}$")
var incoming = promauto.NewHistogramVec(prometheus.HistogramOpts{Name: "http_server_request_duration_seconds", Help: "Inbound request duration.", Buckets: prometheus.DefBuckets}, []string{"route", "code"})
var active = promauto.NewGauge(prometheus.GaugeOpts{Name: "http_server_in_flight_requests", Help: "Active inbound requests."})
var outgoing = promauto.NewHistogramVec(prometheus.HistogramOpts{Name: "http_client_request_duration_seconds", Help: "Outbound request duration.", Buckets: prometheus.DefBuckets}, []string{"peer", "code"})

type key struct{}
type details struct {
	id    string
	attrs []any
}

func Fields(ctx context.Context, attrs ...any) {
	if d, ok := ctx.Value(key{}).(*details); ok {
		d.attrs = append(d.attrs, attrs...)
	}
}
func Logger(ctx context.Context) *slog.Logger {
	if d, ok := ctx.Value(key{}).(*details); ok {
		return slog.With("request_id", d.id)
	}
	return slog.Default()
}

type writer struct {
	http.ResponseWriter
	status int
}

func (w *writer) WriteHeader(status int) { w.status = status; w.ResponseWriter.WriteHeader(status) }
func Server(next http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get("X-Request-ID")
		if !validID.MatchString(id) {
			var buf [16]byte
			_, _ = rand.Read(buf[:])
			id = hex.EncodeToString(buf[:])
		}
		d := &details{id: id}
		r = r.WithContext(context.WithValue(r.Context(), key{}, d))
		r.Pattern = ""
		w.Header().Set("X-Request-ID", id)
		out := &writer{w, 200}
		start := time.Now()
		active.Inc()
		defer active.Dec()
		next.ServeHTTP(out, r)
		elapsed := time.Since(start)
		route := r.Pattern
		if route == "" || route == "/" {
			route = "unmatched"
		}
		incoming.WithLabelValues(route, strconv.Itoa(out.status)).Observe(elapsed.Seconds())
		attrs := []any{"method", r.Method, "route", route, "status", out.status, "duration_ms", elapsed.Milliseconds()}
		Logger(r.Context()).Info("request", append(attrs, d.attrs...)...)
	})
	return mux
}

type Transport struct{ Base http.RoundTripper }

func (t Transport) RoundTrip(r *http.Request) (*http.Response, error) {
	req := r.Clone(r.Context())
	if d, ok := req.Context().Value(key{}).(*details); ok {
		req.Header.Set("X-Request-ID", d.id)
	}
	start := time.Now()
	res, err := t.Base.RoundTrip(req)
	elapsed := time.Since(start)
	peer := req.URL.Hostname()
	attrs := []any{"peer", peer, "duration_ms", elapsed.Milliseconds()}
	code := "error"
	if err != nil {
		attrs = append(attrs, "error", err.Error())
	} else {
		code = strconv.Itoa(res.StatusCode)
		attrs = append(attrs, "status", res.StatusCode)
	}
	outgoing.WithLabelValues(peer, code).Observe(elapsed.Seconds())
	Logger(req.Context()).Info("call", attrs...)
	return res, err
}
