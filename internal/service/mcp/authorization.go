package mcp

import (
	"context"
	"fmt"

	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/pkg/apierrors"
)

// Human API users have roles, while MCP clients are scoped to a server allowlist.
// A client identity must never inherit a human user's access.
func authorizeServerCall(ctx context.Context, server *model.McpServer) error {
	if !server.Enabled {
		return fmt.Errorf("MCP server %s is disabled: %w", server.Name, apierrors.ErrForbidden)
	}
	mode, _ := ctx.Value("mode").(model.ServerMode)
	if ctx.Value("client") != nil {
		return authorizeClient(ctx, server.Name)
	}
	if mode == model.ModeDev {
		return nil
	}
	user, _ := ctx.Value("user").(*model.User)
	if !model.IsEnterpriseMode(mode) || user == nil {
		return apierrors.ErrForbidden
	}
	return nil
}

func authorizeClient(ctx context.Context, serverName string) error {
	client, _ := ctx.Value("client").(*model.McpClient)
	if client == nil || !client.CheckHasServerAccess(serverName) {
		return fmt.Errorf("client is not authorized to access MCP server %s: %w", serverName, apierrors.ErrForbidden)
	}
	return nil
}
