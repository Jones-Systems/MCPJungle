package mcp

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"testing"
	"time"

	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/pkg/types"
)

// An OAuth upstream that answers initialize anonymously and only returns 401 from tools/list.
func TestA4OAuthLate401(t *testing.T) {
	service, setup := newOAuthCapableService(t)
	up := newMockOAuthUpstream(t)
	target, _ := url.Parse(up.server.URL)
	proxy := httputil.NewSingleHostReverseProxy(target)
	front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if r.Header.Get("Authorization") == "" && (bytes.Contains(body, []byte(`"initialize"`)) || bytes.Contains(body, []byte(`notifications/initialized`))) {
			r.Header.Set("Authorization", "Bearer "+up.accessToken)
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		proxy.ServeHTTP(w, r)
	}))
	defer front.Close()
	input := types.RegisterServerInput{Name: "late", Transport: "streamable_http", URL: front.URL + "/mcp", OAuthRedirectURI: "http://127.0.0.1:9999/cb", OAuthClientID: "mock-client-id"}
	s, _ := model.NewStreamableHTTPServer("late", "", input.URL, "", nil, "stateless")
	err := service.RegisterMcpServerWithOAuthSupport(context.Background(), &input, s, false, "")
	t.Logf("RESULT register: %v", err)
	var pending *UpstreamOAuthAuthorizationPendingError
	if !errors.As(err, &pending) {
		return
	}
	var session model.UpstreamOAuthPendingSession
	setup.DB.First(&session)
	_, err = service.CompleteUpstreamOAuthSession(context.Background(), session.SessionID, "mock-auth-code", session.State)
	t.Logf("RESULT complete: %v", err)
	tools, err := service.ListTools()
	t.Logf("RESULT tools=%d err=%v", len(tools), err)
	var ddl string
	setup.DB.Raw("select sql from sqlite_master where name='mcp_servers'").Scan(&ddl)
	t.Logf("RESULT %.60s", ddl)
}

func TestA4InitTimeoutMessage(t *testing.T) {
	s, _ := registrationFixture(t, "slow-init", map[string]string{"MCPJUNGLE_FIXTURE_NO_INIT": "1"})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second) // stands in for the 45s RegistrationDeadline
	defer cancel()
	start := time.Now()
	_, err := runRegistrationStdioServer(ctx, s, 60)
	t.Logf("RESULT after %v: %v", time.Since(start).Round(100*time.Millisecond), err)
}

func TestA4StartupTombstones(t *testing.T) {
	_, db := registrationService(t)
	db.Exec("PRAGMA journal_mode=WAL")
	start := time.Now()
	registrationServiceForDB(t, db).Shutdown()
	t.Logf("RESULT startup, 0 retired names: %v", time.Since(start))
	rows := make([]model.RegistrationLifecycle, 500)
	for n := 0; n < 4; n++ {
		for i := range rows {
			rows[i] = model.RegistrationLifecycle{Name: time.Now().Format("150405.000000000") + string(rune('a'+n)) + strconvItoa(i), Definition: "{}", State: "retired", Fenced: true}
		}
		if err := db.Create(&rows).Error; err != nil {
			t.Fatal(err)
		}
	}
	start = time.Now()
	registrationServiceForDB(t, db).Shutdown()
	t.Logf("RESULT startup, 2000 retired names: %v", time.Since(start))
}

func strconvItoa(i int) string { return string(rune('0'+i/100)) + string(rune('0'+i/10%10)) + string(rune('0'+i%10)) }
