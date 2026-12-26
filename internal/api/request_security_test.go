package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/internal/service/config"
	"github.com/mcpjungle/mcpjungle/internal/service/user"
	"github.com/mcpjungle/mcpjungle/pkg/testhelpers"
	"github.com/stretchr/testify/require"
)

func TestInitRequestPolicy(t *testing.T) {
	t.Setenv("MCPJUNGLE_INIT_TOKEN", "fixture")
	setup := testhelpers.SetupTestDB(t)
	t.Cleanup(setup.Cleanup)
	s, err := NewServer(&ServerOptions{ConfigService: config.NewServerConfigService(setup.DB), UserService: user.NewUserService(setup.DB)})
	require.NoError(t, err)
	for _, tc := range []struct {
		media, header, token string
		status               int
	}{
		{"text/plain", "Authorization", "Bearer fixture", 415},
		{"", "Authorization", "Bearer fixture", 415},
		{"application/json; charset", "Authorization", "Bearer fixture", 415},
		{"application/json", "", "", 401},
		{"application/json", "Authorization", "fixture", 401},
		{"application/json", "X-Init-Token", "incorrect", 401},
		{"application/json; charset=utf-8", "X-Init-Token", "fixture", 200},
	} {
		req := httptest.NewRequest("POST", "/init", strings.NewReader(`{"mode":"production"}`))
		req.Header.Set("Content-Type", tc.media)
		if tc.header != "" {
			req.Header.Set(tc.header, tc.token)
		}
		w := httptest.NewRecorder()
		s.Router().ServeHTTP(w, req)
		require.Equal(t, tc.status, w.Code)
	}
	mode, err := s.GetMode()
	require.NoError(t, err)
	require.Equal(t, model.ModeEnterprise, mode)
}

func TestCrossOriginRequestsRejected(t *testing.T) {
	setup := testhelpers.SetupTestDB(t)
	t.Cleanup(setup.Cleanup)
	s, err := NewServer(&ServerOptions{ConfigService: config.NewServerConfigService(setup.DB)})
	require.NoError(t, err)
	require.NoError(t, s.InitDev())
	for _, path := range []string{"/api/v0/tools/invoke", "/api/dashboard/servers", "/mcp", "/sse", "/message", "/v0/groups/group/mcp", "/init"} {
		for _, header := range []string{"Origin", "Sec-Fetch-Site"} {
			req := httptest.NewRequest(http.MethodPost, path, nil)
			value := "cross-site"
			if header == "Origin" {
				value = "https://other.example"
			}
			req.Header.Set(header, value)
			w := httptest.NewRecorder()
			s.Router().ServeHTTP(w, req)
			require.Equal(t, 403, w.Code, "%s on %s", header, path)
		}
	}
}

func TestLoopbackRequestAuthority(t *testing.T) {
	t.Setenv("MCPJUNGLE_ALLOWED_HOSTS", "gateway.example:8443, proxy.example")
	t.Setenv("MCPJUNGLE_PUBLIC_URL", "")
	s, err := NewServer(&ServerOptions{BindHost: "127.0.0.1", BindPort: "8080"})
	require.NoError(t, err)
	for _, tc := range []struct {
		host, origin string
		status       int
	}{
		{"127.0.0.1:8080", "", 415},
		{"localhost:8080", "http://LOCALHOST:8080", 415},
		{"[::1]:8080", "http://[::1]:8080", 415},
		{"other.example:8080", "", 403},
		{"localhost:8000", "", 403},
		{"localhost:8080", "http://localhost:8081", 403},
		{"localhost:8080", "https://localhost:8080", 403},
		{"localhost:8080", "http://localhost:8080/path", 403},
		{"localhost:8080", "null", 403},
		{"localhost:8080", "http://127.0.0.1:8080", 403},
		{"gateway.example:8443", "", 415},
		{"gateway.example:8080", "", 403},
		{"proxy.example", "", 415},
		{"localhost:8080@other.example", "", 403},
	} {
		req := httptest.NewRequest("POST", "/init", nil)
		req.Host = tc.host
		req.Header.Set("X-Forwarded-Proto", "https")
		if tc.origin != "" {
			req.Header.Set("Origin", tc.origin)
		}
		w := httptest.NewRecorder()
		s.Router().ServeHTTP(w, req)
		require.Equal(t, tc.status, w.Code, "%s with %s", tc.host, tc.origin)
	}
}

func TestInitRespectsConfiguredMode(t *testing.T) {
	t.Setenv("MCPJUNGLE_INIT_TOKEN", "fixture")
	setup := testhelpers.SetupTestDB(t)
	t.Cleanup(setup.Cleanup)
	s, err := NewServer(&ServerOptions{DesiredServerMode: model.ModeEnterprise, ConfigService: config.NewServerConfigService(setup.DB), UserService: user.NewUserService(setup.DB)})
	require.NoError(t, err)
	for _, tc := range []struct {
		mode   string
		status int
	}{{"development", 403}, {"production", 200}} {
		req := httptest.NewRequest("POST", "/init", strings.NewReader(`{"mode":"`+tc.mode+`"}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer fixture")
		w := httptest.NewRecorder()
		s.Router().ServeHTTP(w, req)
		require.Equal(t, tc.status, w.Code)
	}
	mode, err := s.GetMode()
	require.NoError(t, err)
	require.Equal(t, model.ModeEnterprise, mode)
}

func TestCallbackAuthorityOnSharedListener(t *testing.T) {
	t.Setenv("MCPJUNGLE_ALLOWED_HOSTS", "gateway.example:8080")
	policy, err := newRequestPolicy(&ServerOptions{BindHost: "0.0.0.0", BindPort: "8080"})
	require.NoError(t, err)
	req := httptest.NewRequest("POST", "/api/dashboard/servers", nil)
	req.Host = "unlisted.example:8080"
	require.False(t, policy.trustedAuthority(req, true))
	req.Host = "gateway.example:8080"
	require.True(t, policy.trustedAuthority(req, true))
}

func TestDefaultPortAndTLSOrigin(t *testing.T) {
	policy := requestPolicy{bindHost: "::1", bindPort: "443"}
	req := httptest.NewRequest("POST", "https://[::1]/init", nil)
	req.Header.Set("Origin", "https://[::1]:443")
	require.True(t, policy.trustedAuthority(req, false))
	require.True(t, policy.sameOriginRequest(req))
	req.Header.Add("Origin", "https://other.example")
	require.False(t, policy.sameOriginRequest(req))
}
