package api

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/mark3labs/mcp-go/server"
	"github.com/mcpjungle/mcpjungle/internal/service/mcp"
	"github.com/mcpjungle/mcpjungle/internal/telemetry"
	"github.com/mcpjungle/mcpjungle/pkg/testhelpers"
	"github.com/stretchr/testify/require"
)

func TestDashboardOAuthUsesRequestCancellation(t *testing.T) {
	db := testhelpers.SetupTestDB(t).DB
	service, err := mcp.NewMCPService(&mcp.ServiceConfig{
		DB: db, McpProxyServer: server.NewMCPServer("proxy", "1"), SseMcpProxyServer: server.NewMCPServer("sse", "1"),
		McpServerInitReqTimeout: 2, Metrics: telemetry.NewNoopCustomMetrics(),
	})
	require.NoError(t, err)
	t.Cleanup(service.Shutdown)

	var upstreamRequests atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		upstreamRequests.Add(1)
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer upstream.Close()

	api := &Server{mcpService: service}
	router := gin.New()
	router.POST("/servers", api.dashboardRegisterServerHandler())
	router.GET("/oauth/session/:id", api.dashboardOAuthSessionHandler())
	router.GET("/oauth/callback", api.dashboardOAuthCallbackHandler())
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, tc := range []struct{ method, path, body string }{
		{http.MethodPost, "/servers", fmt.Sprintf(`{"name":"test","transport":"streamable_http","url":%q}`, upstream.URL)},
		{http.MethodGet, "/oauth/session/test-session", ""},
		{http.MethodGet, "/oauth/callback?code=test-code&state=test-state", ""},
	} {
		t.Run(tc.path, func(t *testing.T) {
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body)).WithContext(ctx)
			req.Header.Set("Content-Type", "application/json")
			router.ServeHTTP(rec, req)
			require.Equal(t, http.StatusInternalServerError, rec.Code)
		})
	}
	require.Zero(t, upstreamRequests.Load())
}
