package mcp

import (
	"context"
	"testing"
	"time"
)

func probeContract(t *testing.T, m *MCPService, kind string) {
	timed(kind+": delete the hung server", 3*time.Second, func(ctx context.Context) error {
		return m.DeregisterMcpServer("hung")
	})
}
