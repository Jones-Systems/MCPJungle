package mcp

import (
	"testing"

	"github.com/mark3labs/mcp-go/server"
	"github.com/mcpjungle/mcpjungle/internal/telemetry"
	"gorm.io/gorm"
)

func probeNewService(t *testing.T, d *gorm.DB) *MCPService {
	m, err := NewMCPService(&ServiceConfig{DB: d, RegistrationSingleWriter: true, McpProxyServer: server.NewMCPServer("fixture", "1", server.WithToolCapabilities(true)), SseMcpProxyServer: server.NewMCPServer("sse", "1", server.WithToolCapabilities(true)), Metrics: telemetry.NewNoopCustomMetrics(), McpServerInitReqTimeout: 10, SessionManager: NewSessionManager(&SessionManagerConfig{DB: d, IdleTimeoutSec: 0, InitReqTimeoutSec: 10})})
	if err != nil {
		t.Fatal(err)
	}
	if !m.registration.enabled {
		t.Fatal("contract not enabled")
	}
	return m
}
