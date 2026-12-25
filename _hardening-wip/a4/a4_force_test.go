package api

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"
)

func TestA4ForceManagedName(t *testing.T) {
	r := registrationAPIFixture(t, true)
	exe, _ := os.Executable()
	def := fmt.Sprintf(`{"name":"managed","transport":"stdio","command":%q,"args":["-test.run=^TestA4Backend$"],"env":{"A4_BACKEND":"1"}}`, exe)
	w := registrationAPIRequest(r, http.MethodPost, "/api/v0/servers?registration_contract=1", def)
	t.Logf("RESULT managed create: %d %.60s", w.Code, w.Body)
	w = registrationAPIRequest(r, http.MethodPost, "/api/v0/servers?force=true", def)
	t.Logf("RESULT legacy force on managed name: %d %s", w.Code, w.Body)
	w = registrationAPIRequest(r, http.MethodGet, "/api/v0/servers", "")
	t.Logf("RESULT servers after: %s", w.Body)
	w = registrationAPIRequest(r, http.MethodPost, "/api/v0/servers", def)
	t.Logf("RESULT plain legacy create afterwards: %d %s", w.Code, w.Body)
}

func TestA4ForceWhileSlotBusy(t *testing.T) {
	r := registrationAPIFixture(t, true)
	quick := a4Upstream(t, func(string) {})
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	slow := a4Upstream(t, func(m string) {
		if m == "tools/list" {
			once.Do(func() { close(entered) })
			<-release
		}
	})
	defef := func(name, url string) string { return fmt.Sprintf(`{"name":%q,"transport":"streamable_http","url":%q}`, name, url) }
	w := registrationAPIRequest(r, http.MethodPost, "/api/v0/servers", defef("quick", quick))
	t.Logf("RESULT create quick: %d", w.Code)
	done := make(chan struct{})
	go func() { registrationAPIRequest(r, http.MethodPost, "/api/v0/servers", defef("slow", slow)); close(done) }()
	<-entered
	ctx, cancel := context.WithTimeout(context.Background(), time.Second) // stands in for the 45s registration deadline
	defer cancel()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v0/servers?force=true", bytes.NewBufferString(defef("quick", quick))).WithContext(ctx)
	req.Header.Set("Content-Type", "application/json")
	start := time.Now()
	r.ServeHTTP(rec, req)
	t.Logf("RESULT force quick while slow registers: %d %s after %v", rec.Code, rec.Body, time.Since(start).Round(time.Millisecond))
	close(release)
	<-done
	w = registrationAPIRequest(r, http.MethodGet, "/api/v0/servers", "")
	t.Logf("RESULT servers after: %s", w.Body)
}
