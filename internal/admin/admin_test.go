package admin

import (
	"encoding/json"
	"net/http/httptest"
	"testing"

	"github.com/pritishsharma2006/FluxMQ/internal/config"
)

func TestHealthLifecycle(t *testing.T) {
	h := New(config.Config{BrokerID: "a", Mode: "standalone"})
	check := func(method, path string, code int, state string) {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(method, path, nil))
		if w.Code != code {
			t.Fatalf("%s %s: %d", method, path, w.Code)
		}
		if state != "" {
			var r Report
			if err := json.Unmarshal(w.Body.Bytes(), &r); err != nil || r.State != state || r.Ready || r.ID != "a" || r.Metrics != nil || w.Header().Get("Cache-Control") != "no-store" {
				t.Fatal(w.Body.String(), err)
			}
		}
	}
	check("GET", "/health", 200, "recovering")
	check("GET", "/ready", 503, "recovering")
	check("POST", "/metrics", 405, "")
	check("GET", "/debug/pprof", 404, "")
	h.Stop()
	check("GET", "/health", 503, "stopping")
	check("GET", "/ready", 503, "stopping")
}
