package weatherapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"weather/internal/config"
	"weather/internal/provider"
)

type forecastFunc func(context.Context, string) (provider.Forecast, error)

func (f forecastFunc) Forecast(ctx context.Context, city string) (provider.Forecast, error) {
	return f(ctx, city)
}

func TestCacheFallback(t *testing.T) {
	var failure error
	client := forecastFunc(func(_ context.Context, city string) (provider.Forecast, error) {
		return provider.Forecast{City: city, TempC: 3}, failure
	})
	api := New(config.Config{Budget: time.Second, TTL: time.Hour}, client)
	for _, step := range []struct {
		city    string
		failure error
		status  int
		source  string
	}{
		{"Tomsk", nil, 200, "provider"},
		{"Tomsk", provider.ErrUnavailable, 200, "cache"},
		{"Kursk", provider.ErrUnavailable, 503, ""},
		{"Tomsk", provider.ErrNotFound, 404, ""},
		{"", nil, 400, ""},
	} {
		failure = step.failure
		w := httptest.NewRecorder()
		api.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/weather?city="+step.city, nil))
		var body summary
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		if w.Code != step.status || body.Source != step.source {
			t.Fatalf("%s: status %d, source %q", step.city, w.Code, body.Source)
		}
	}
}
