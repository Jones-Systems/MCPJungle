package mcp

import (
	"context"
	"sync/atomic"

	"github.com/mark3labs/mcp-go/client"
	"github.com/mcpjungle/mcpjungle/internal/model"
)

func wrapCreate(f func(context.Context, *model.McpServer, int) (*client.Client, error), n *atomic.Int32) func(context.Context, *model.McpServer, int) (*client.Client, error) {
	return func(ctx context.Context, s *model.McpServer, i int) (*client.Client, error) {
		n.Add(1)
		return f(ctx, s, i)
	}
}
