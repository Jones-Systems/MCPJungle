package api

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	mcpserver "github.com/mark3labs/mcp-go/server"
	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/internal/service/config"
	mcpsvc "github.com/mcpjungle/mcpjungle/internal/service/mcp"
	"github.com/mcpjungle/mcpjungle/internal/service/toolgroup"
	"github.com/mcpjungle/mcpjungle/internal/telemetry"
	"github.com/mcpjungle/mcpjungle/pkg/testhelpers"
	"github.com/mcpjungle/mcpjungle/pkg/types"
	"github.com/stretchr/testify/require"
	"gorm.io/datatypes"
)

const (
	mcpInitializeMessage = `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"test","version":"1"}}}`
	mcpPingMessage       = `{"jsonrpc":"2.0","id":2,"method":"ping"}`
)

func mcpHTTPPost(handler http.Handler, path, sessionID, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set(mcpserver.HeaderKeySessionID, sessionID)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, req)
	return response
}

func initializeInboundSession(t *testing.T, handler http.Handler, path string) string {
	t.Helper()
	response := mcpHTTPPost(handler, path, "", mcpInitializeMessage)
	require.Equal(t, http.StatusOK, response.Code, response.Body.String())
	sessionID := response.Header().Get(mcpserver.HeaderKeySessionID)
	require.NotEmpty(t, sessionID, response.Body.String())
	return sessionID
}

func openInboundStream(t *testing.T, httpServer *httptest.Server, path, sessionID string) *http.Response {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	t.Cleanup(cancel)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, httpServer.URL+path, nil)
	require.NoError(t, err)
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set(mcpserver.HeaderKeySessionID, sessionID)
	res, err := httpServer.Client().Do(req)
	require.NoError(t, err)
	t.Cleanup(func() { _ = res.Body.Close() })
	require.Equal(t, http.StatusOK, res.StatusCode)
	return res
}

func TestInboundMCPIdleExpirationTerminatesSessionAndStream(t *testing.T) {
	proxy := mcpserver.NewMCPServer("proxy", "1")
	transports := newMCPHTTPTransports(proxy, nil, "", 50*time.Millisecond)
	t.Cleanup(func() { require.NoError(t, transports.shutdown(context.Background())) })
	handler := http.HandlerFunc(transports.serveStreamable)
	httpServer := httptest.NewServer(handler)
	t.Cleanup(httpServer.Close)

	const path = "/mcp"
	sessionID := initializeInboundSession(t, handler, path)
	require.Equal(t, http.StatusOK, mcpHTTPPost(handler, path, sessionID, mcpPingMessage).Code)
	stream := openInboundStream(t, httpServer, path, sessionID)
	_, err := io.ReadAll(stream.Body)
	require.NoError(t, err, "idle expiry must end a live GET stream")
	require.Equal(t, http.StatusNotFound, mcpHTTPPost(handler, path, sessionID, mcpPingMessage).Code)

	get := httptest.NewRequest(http.MethodGet, path, nil)
	get.Header.Set(mcpserver.HeaderKeySessionID, sessionID)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, get)
	require.Equal(t, http.StatusNotFound, response.Code)
}

func newTransportTestGateway(t *testing.T, upstreamURL string) (*Server, string) {
	t.Helper()
	upstream, err := model.NewStreamableHTTPServer("fixture", "", upstreamURL, "", nil, types.SessionModeStateful)
	require.NoError(t, err)
	return transportTestGatewayFor(t, upstream)
}

func transportTestGatewayFor(t *testing.T, upstream *model.McpServer) (*Server, string) {
	t.Helper()
	setup := testhelpers.SetupTestDB(t)
	t.Cleanup(setup.Cleanup)
	sql, err := setup.DB.DB()
	require.NoError(t, err)
	sql.SetMaxOpenConns(1)
	require.NoError(t, setup.DB.Create(upstream).Error)
	require.NoError(t, setup.DB.Create(&model.Tool{
		Name: "call", ServerID: upstream.ID, Enabled: true, InputSchema: datatypes.JSON(`{"type":"object"}`),
	}).Error)
	const originalURI = "file:///fixture"
	resourceURI := "mcpj://res/fixture/" + base64.RawStdEncoding.EncodeToString([]byte(originalURI))
	require.NoError(t, setup.DB.Create(&model.Resource{
		Name: "read", URI: resourceURI, OriginalURI: originalURI, ServerID: upstream.ID, Enabled: true,
	}).Error)

	proxy := mcpserver.NewMCPServer("proxy", "1", mcpserver.WithToolCapabilities(false))
	sse := mcpserver.NewMCPServer("legacy proxy", "1")
	service, err := mcpsvc.NewMCPService(&mcpsvc.ServiceConfig{
		DB: setup.DB, McpProxyServer: proxy, SseMcpProxyServer: sse, Metrics: telemetry.NewNoopCustomMetrics(),
		McpServerInitReqTimeout: 2,
	})
	require.NoError(t, err)
	t.Cleanup(service.Shutdown)
	groups, err := toolgroup.NewToolGroupService(setup.DB, service)
	require.NoError(t, err)
	gateway, err := NewServer(&ServerOptions{
		MCPProxyServer: proxy, SseMcpProxyServer: sse, MCPService: service, ToolGroupService: groups,
		ConfigService: config.NewServerConfigService(setup.DB), Metrics: telemetry.NewNoopCustomMetrics(),
	})
	require.NoError(t, err)
	require.NoError(t, gateway.InitDev())
	t.Cleanup(func() { require.NoError(t, gateway.Shutdown(context.Background())) })
	return gateway, resourceURI
}

func TestLegacySSECallCanceledOnTransportRetirement(t *testing.T) {
	for _, scope := range []string{"group deletion", "gateway shutdown"} {
		t.Run(scope, func(t *testing.T) {
			entered := make(chan struct{})
			canceled := make(chan struct{})
			release := make(chan struct{})
			upstream := mcpserver.NewSSEServer(mcpserver.NewMCPServer("upstream", "1"))
			upstreamHTTP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost {
					body, err := io.ReadAll(r.Body)
					var message struct{ Method string }
					if err != nil || json.Unmarshal(body, &message) != nil {
						http.Error(w, "invalid fixture request", http.StatusBadRequest)
						return
					}
					if message.Method == "tools/call" {
						close(entered)
						select {
						case <-r.Context().Done():
							close(canceled)
						case <-release:
						}
						return
					}
					r.Body = io.NopCloser(bytes.NewReader(body))
				}
				upstream.ServeHTTP(w, r)
			}))
			t.Cleanup(upstreamHTTP.Close)
			// End the fixture even if the gateway leaves its worker detached.
			defer close(release)
			record, err := model.NewSSEServer("fixture", "", upstreamHTTP.URL+"/sse", "", types.SessionModeStateless)
			require.NoError(t, err)
			gateway, _ := transportTestGatewayFor(t, record)
			clientHTTP := httptest.NewServer(gateway.Router())
			t.Cleanup(clientHTTP.Close)

			const group = "legacy"
			path := ""
			if scope == "group deletion" {
				require.NoError(t, gateway.toolGroupService.CreateToolGroup(&model.ToolGroup{
					Name: group, IncludedTools: datatypes.JSON(`["fixture__call"]`),
				}))
				path = "/v0/groups/" + group
			}
			stream := openInboundStream(t, clientHTTP, path+"/sse", "")
			events := bufio.NewReader(stream.Body)
			event, err := events.ReadString('\n')
			require.NoError(t, err)
			require.Contains(t, event, "event: endpoint")
			data, err := events.ReadString('\n')
			require.NoError(t, err)
			endpoint := strings.TrimSpace(strings.TrimPrefix(data, "data:"))
			require.Contains(t, endpoint, path+"/message?sessionId=")
			require.Equal(t, http.StatusAccepted, mcpHTTPPost(gateway.Router(), endpoint, "", mcpInitializeMessage).Code)
			for {
				line, err := events.ReadString('\n')
				require.NoError(t, err)
				if strings.HasPrefix(line, "data:") {
					require.Contains(t, line, `"serverInfo"`)
					break
				}
			}
			const call = `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"fixture__call"}}`
			require.Equal(t, http.StatusAccepted, mcpHTTPPost(gateway.Router(), endpoint, "", call).Code)

			select {
			case <-entered:
			case <-time.After(3 * time.Second):
				t.Fatal("the detached call did not reach the stateless upstream")
			}
			if scope == "group deletion" {
				require.NoError(t, gateway.toolGroupService.DeleteToolGroup(group))
			} else {
				require.NoError(t, gateway.Shutdown(context.Background()))
			}
			select {
			case <-canceled:
			case <-time.After(2 * time.Second):
				t.Fatal("the detached upstream call survived SSE transport retirement")
			}
		})
	}
}

func TestUnusedStreamableTransportDoesNotStartSweeper(t *testing.T) {
	gateway, _ := newTransportTestGateway(t, "http://localhost/fixture")
	transports := gateway.proxyTransports
	require.Nil(t, transports.streamable)
	require.NoError(t, gateway.Shutdown(context.Background()))
	response := mcpHTTPPost(gateway.Router(), "/mcp", "", mcpInitializeMessage)
	require.Equal(t, http.StatusServiceUnavailable, response.Code)
	require.Nil(t, transports.streamable)
}

func TestToolGroupTransportLifetimeFollowsLiveGroup(t *testing.T) {
	gateway, _ := newTransportTestGateway(t, "http://localhost/fixture")
	httpServer := httptest.NewServer(gateway.Router())
	t.Cleanup(httpServer.Close)
	const (
		group = "dev-tools"
		path  = "/v0/groups/" + group
	)
	create := func() {
		require.NoError(t, gateway.toolGroupService.CreateToolGroup(&model.ToolGroup{
			Name: group, IncludedTools: datatypes.JSON(`["fixture__call"]`),
		}))
	}
	create()
	wrappers := make(chan *mcpHTTPTransports, 8)
	for i := 0; i < cap(wrappers); i++ {
		go func() { wrappers <- gateway.getGroupTransports(group) }()
	}
	first := <-wrappers
	require.NotNil(t, first)
	for i := 1; i < cap(wrappers); i++ {
		require.Same(t, first, <-wrappers)
	}

	id := initializeInboundSession(t, gateway.Router(), path+"/mcp")
	require.Equal(t, http.StatusOK, mcpHTTPPost(gateway.Router(), path+"/mcp", id, mcpPingMessage).Code)
	streamable := openInboundStream(t, httpServer, path+"/mcp", id)
	legacy := openInboundStream(t, httpServer, path+"/sse", "")
	legacyEvents := bufio.NewReader(legacy.Body)
	event, err := legacyEvents.ReadString('\n')
	require.NoError(t, err)
	require.Contains(t, event, "event: endpoint")
	endpoint, err := legacyEvents.ReadString('\n')
	require.NoError(t, err)
	require.Contains(t, endpoint, path+"/message?sessionId=")

	require.NoError(t, gateway.toolGroupService.DeleteToolGroup(group))
	require.ErrorIs(t, first.lifetime.Err(), context.Canceled)
	_, err = io.ReadAll(streamable.Body)
	require.NoError(t, err)
	_, err = io.ReadAll(legacyEvents)
	require.NoError(t, err)
	require.Nil(t, gateway.getGroupTransports(group))
	require.Equal(t, http.StatusNotFound, mcpHTTPPost(gateway.Router(), path+"/mcp", id, mcpPingMessage).Code)

	create()
	require.NotSame(t, first, gateway.getGroupTransports(group))
	require.Equal(t, http.StatusNotFound, mcpHTTPPost(gateway.Router(), path+"/mcp", id, mcpPingMessage).Code)
	newID := initializeInboundSession(t, gateway.Router(), path+"/mcp")
	require.Equal(t, http.StatusOK, mcpHTTPPost(gateway.Router(), path+"/mcp", newID, mcpPingMessage).Code)
	groupStream := openInboundStream(t, httpServer, path+"/sse", "")
	globalID := initializeInboundSession(t, gateway.Router(), "/mcp")
	globalStream := openInboundStream(t, httpServer, "/mcp", globalID)
	globalLegacy := openInboundStream(t, httpServer, "/sse", "")

	require.NoError(t, gateway.Shutdown(context.Background()))
	for _, stream := range []*http.Response{groupStream, globalStream, globalLegacy} {
		_, err := io.ReadAll(stream.Body)
		require.NoError(t, err, "shutdown must end the embedded stream")
	}
	require.Nil(t, gateway.getGroupTransports(group))
	require.Equal(t, http.StatusServiceUnavailable, mcpHTTPPost(gateway.Router(), "/mcp", globalID, mcpPingMessage).Code)
}

func TestMCPAPIHandlersHonorHTTPRequestCancellation(t *testing.T) {
	var contacts atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		contacts.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	}))
	t.Cleanup(upstream.Close)
	gateway, resourceURI := newTransportTestGateway(t, upstream.URL)

	for _, tc := range []struct{ path, body string }{
		{"/tools/invoke", `{"name":"fixture__call"}`},
		{"/prompts/render", `{"name":"fixture__render"}`},
		{"/resources/read", `{"uri":"` + resourceURI + `"}`},
	} {
		t.Run(tc.path, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			request := httptest.NewRequest(http.MethodPost, V0ApiPathPrefix+tc.path, strings.NewReader(tc.body))
			request.Header.Set("Content-Type", "application/json")
			response := httptest.NewRecorder()
			gateway.Router().ServeHTTP(response, request.WithContext(ctx))
			require.Equal(t, http.StatusInternalServerError, response.Code, response.Body.String())
			require.Contains(t, response.Body.String(), "context canceled")
			require.Zero(t, contacts.Load())
		})
	}
}
