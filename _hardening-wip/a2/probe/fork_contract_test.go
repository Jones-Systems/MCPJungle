package mcp

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/mcpjungle/mcpjungle/pkg/types"
)

func probeContract(t *testing.T, m *MCPService, kind string) {
	timed(kind+": GET /capabilities", 3*time.Second, func(ctx context.Context) error {
		if !m.RegistrationContractAvailable() {
			return fmt.Errorf("registration_contract: 0")
		}
		return nil
	})
	timed(kind+": resolve unrelated name", 3*time.Second, func(ctx context.Context) error {
		_, err := m.ResolveRegistration(ctx, "other", &types.RegisterServerInput{Name: "other", Transport: "stdio", Command: "/bin/true"})
		return err
	})
	timed(kind+": register unrelated managed server", 3*time.Second, func(ctx context.Context) error {
		exe, _ := os.Executable()
		in := &types.RegisterServerInput{Name: "fresh", Transport: "stdio", Command: exe, Env: map[string]string{"PROBE_STDIO": "1"}}
		s := probeModel(t, in)
		return m.RegisterManagedMcpServer(ctx, in, s)
	})
	timed(kind+": delete the hung server", 3*time.Second, func(ctx context.Context) error {
		return m.DeregisterMcpServerContext(ctx, "hung")
	})
}
