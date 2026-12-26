package api

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/mark3labs/mcp-go/server"
	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/internal/service/config"
	"github.com/mcpjungle/mcpjungle/internal/service/dashboard"
	"github.com/mcpjungle/mcpjungle/internal/service/mcp"
	"github.com/mcpjungle/mcpjungle/internal/service/mcpclient"
	"github.com/mcpjungle/mcpjungle/internal/service/user"
	"github.com/mcpjungle/mcpjungle/internal/telemetry"
	"github.com/mcpjungle/mcpjungle/pkg/testhelpers"
	"github.com/mcpjungle/mcpjungle/pkg/types"
	"github.com/stretchr/testify/require"
)

func accessFixture(t *testing.T, mode model.ServerMode) *Server {
	t.Helper()
	setup := testhelpers.SetupTestDB(t)
	t.Cleanup(setup.Cleanup)
	db := setup.DB
	srv, err := model.NewStdioServer("sample", "", "example", nil, map[string]string{"ENV_KEY": "private-value"}, "")
	require.NoError(t, err)
	require.NoError(t, db.Create(srv).Error)
	require.NoError(t, db.Create(&model.User{Username: "user", Role: types.UserRoleUser, AccessToken: "user-token"}).Error)
	require.NoError(t, db.Create(&model.User{Username: "admin", Role: types.UserRoleAdmin, AccessToken: "admin-token"}).Error)
	require.NoError(t, db.Create(&model.McpClient{Name: "client", AccessToken: "client-token", AllowList: []byte(`["sample"]`)}).Error)
	opts := &ServerOptions{
		ConfigService: config.NewServerConfigService(db), UserService: user.NewUserService(db),
		MCPClientService: mcpclient.NewMCPClientService(db), DashboardService: dashboard.NewService(db, false),
		MCPProxyServer: server.NewMCPServer("test", "1"), SseMcpProxyServer: server.NewMCPServer("test-sse", "1"),
	}
	_, err = opts.ConfigService.Init(mode)
	require.NoError(t, err)
	opts.MCPService, err = mcp.NewMCPService(&mcp.ServiceConfig{DB: db, McpProxyServer: opts.MCPProxyServer, SseMcpProxyServer: opts.SseMcpProxyServer, Metrics: telemetry.NewNoopCustomMetrics()})
	require.NoError(t, err)
	t.Cleanup(opts.MCPService.Shutdown)
	s, err := NewServer(opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Shutdown(context.Background())) })
	return s
}

func TestServerEnvironmentVisibilityAndBearer(t *testing.T) {
	s := accessFixture(t, model.ModeEnterprise)
	for _, tc := range []struct {
		path, auth string
		status     int
		env        bool
	}{
		{"/api/v0/servers", "user-token", 401, false},
		{"/api/v0/servers", "Bearer client-token", 401, false},
		{"/api/v0/servers", "Bearer user-token", 200, false},
		{"/api/v0/servers", "Bearer admin-token", 200, true},
		{"/mcp", "client-token", 401, false},
	} {
		req := httptest.NewRequest("GET", tc.path, nil)
		req.Header.Set("Authorization", tc.auth)
		w := httptest.NewRecorder()
		s.Router().ServeHTTP(w, req)
		require.Equal(t, tc.status, w.Code)
		require.Equal(t, tc.env, strings.Contains(w.Body.String(), "private-value"))
		if tc.status == 200 {
			require.Contains(t, w.Body.String(), "sample")
		}
	}
}

func TestJSONRoutesAndBodylessCompatibility(t *testing.T) {
	s := accessFixture(t, model.ModeDev)
	for _, tc := range []struct {
		method, path string
		status       int
	}{
		{"POST", "/api/v0/servers", 415},
		{"POST", "/api/v0/servers/sample/resolve", 415},
		{"POST", "/api/v0/tools/invoke", 415},
		{"POST", "/api/v0/resources/read", 415},
		{"POST", "/api/v0/prompts/render", 415},
		{"PUT", "/api/v0/tool-groups/sample", 415},
		{"PATCH", "/api/dashboard/servers/sample/enabled", 415},
		{"POST", "/api/v0/tools/enable", 400},
		{"DELETE", "/api/v0/servers/missing", 404},
		{"GET", "/api/dashboard/oauth/callback", 400},
		{"GET", "/api/v0/servers", 200},
	} {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		req.Header.Set("Origin", "http://example.com")
		w := httptest.NewRecorder()
		s.Router().ServeHTTP(w, req)
		require.Equal(t, tc.status, w.Code, tc.path)
		if tc.status == 200 {
			require.Contains(t, w.Body.String(), "private-value")
		}
	}
}

func TestDashboardBaseURL(t *testing.T) {
	for _, tc := range []struct{ publicURL, expected string }{
		{"", "http://example.com/mcp"},
		{"https://gateway.example/", "https://gateway.example/mcp"},
	} {
		t.Setenv("MCPJUNGLE_PUBLIC_URL", tc.publicURL)
		s := accessFixture(t, model.ModeDev)
		req := httptest.NewRequest("GET", "/api/dashboard/overview", nil)
		req.Header.Set("X-Forwarded-Proto", "https")
		w := httptest.NewRecorder()
		s.Router().ServeHTTP(w, req)
		require.Equal(t, 200, w.Code)
		require.Contains(t, w.Body.String(), tc.expected)
	}
	t.Setenv("MCPJUNGLE_PUBLIC_URL", "https://user@example.com")
	_, err := NewServer(&ServerOptions{})
	require.Error(t, err)
}

func TestBrowserCallbackPolicy(t *testing.T) {
	s := accessFixture(t, model.ModeDev)
	req := httptest.NewRequest("GET", "/api/dashboard/oauth/callback?state=unknown&code=example", nil)
	req.Header.Set("Sec-Fetch-Site", "cross-site")
	w := httptest.NewRecorder()
	s.Router().ServeHTTP(w, req)
	require.Equal(t, 403, w.Code)
	req.Header.Set("Sec-Fetch-Mode", "navigate")
	req.Header.Set("Sec-Fetch-Dest", "document")
	w = httptest.NewRecorder()
	s.Router().ServeHTTP(w, req)
	require.Equal(t, 400, w.Code)

	enterprise := accessFixture(t, model.ModeEnterprise)
	req.Header.Set("Authorization", "Bearer admin-token")
	w = httptest.NewRecorder()
	enterprise.Router().ServeHTTP(w, req)
	require.Equal(t, 403, w.Code)
}
