package mcp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"syscall"

	"github.com/mark3labs/mcp-go/client"
	"github.com/mark3labs/mcp-go/client/transport"
	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/pkg/apierrors"
	"github.com/mcpjungle/mcpjungle/pkg/types"
	"gorm.io/gorm"
)

// connectionErrorPatterns contains common error substrings that indicate a connection problem.
// Used by isConnectionError to determine if a stateful session should be invalidated.
var connectionErrorPatterns = []string{
	"connection refused",
	"connection reset",
	"connection closed",
	"broken pipe",
	"eof",
	"no such host",
	"network is unreachable",
	"timeout",
	"context canceled",
	"context deadline exceeded",
	"transport",
	"dial",
	"i/o timeout",
	"use of closed network connection",
}

// sessionResult holds the result of getting an MCP session.
// It includes the client and whether the caller should close it after use.
type sessionResult struct {
	client      *client.Client
	shouldClose bool // true for stateless sessions, false for stateful sessions

	// For stateful sessions, these are used for reactive invalidation on errors
	serverName     string
	sessionManager *SessionManager
	managed        *ManagedSession
	callCtx        context.Context
}

// closeIfApplicable closes a stateless session or releases a stateful lease.
func (sr *sessionResult) closeIfApplicable() {
	if sr.shouldClose && sr.client != nil {
		_ = sr.client.Close()
	}
	if sr.managed != nil {
		sr.sessionManager.release(sr.managed)
		sr.managed = nil
	}
}

// invalidateOnError checks if the error indicates a connection problem and
// invalidates the stateful session so the next call will create a fresh one.
// This should be called when a tool/prompt call fails with an error.
func (sr *sessionResult) invalidateOnError(err error) {
	if err == nil || sr.shouldClose || sr.sessionManager == nil {
		return // Nothing to invalidate for stateless sessions or no error
	}

	// The SSE SDK can report its own timeout string when its timer and the
	// caller deadline coincide, so also check the caller's context.
	if sr.callCtx != nil && sr.callCtx.Err() != nil && !errors.Is(err, transport.ErrSessionTerminated) {
		return
	}
	if isConnectionError(err) {
		_ = sr.sessionManager.InvalidateSessionIfMatch(sr.serverName, sr.client, err.Error())
	}
}

// getSession returns a session for the given MCP server.
// For stateful servers, it returns a persistent session from the SessionManager.
// For stateless servers, it creates a new session that should be closed after use.
func (m *MCPService) getSession(ctx context.Context, server *model.McpServer) (_ *sessionResult, resultErr error) {
	if server.SessionMode == types.SessionModeStateful {
		managed, err := m.sessionManager.acquireManaged(ctx, server, m.beginSessionStart, m.sessionStartReady)
		if err != nil {
			return nil, err
		}
		return &sessionResult{
			client:         managed.Client,
			serverName:     server.Name,
			sessionManager: m.sessionManager,
			managed:        managed,
			callCtx:        ctx,
		}, nil
	}

	openCtx, finish, err := m.beginSessionStart(ctx, server)
	if err != nil {
		return nil, err
	}
	defer func() { finish(resultErr) }()
	mcpClient, err := createMcpServerConnectionWithLifetime(openCtx, ctx, m.db, server, m.mcpServerInitReqTimeoutSec, true)
	if err != nil {
		return nil, err
	}
	if err := m.sessionStartReady(openCtx, server); err != nil {
		discard := ManagedSession{Client: mcpClient}
		return nil, errors.Join(err, discard.close())
	}
	return &sessionResult{
		client:      mcpClient,
		shouldClose: true,
	}, nil
}

func (m *MCPService) beginSessionStart(ctx context.Context, server *model.McpServer) (context.Context, func(error), error) {
	r := m.registration
	if r != nil {
		if err := r.lock(ctx); err != nil {
			return nil, nil, err
		}
		defer r.unlock()
		if r.stopping {
			return nil, nil, errors.New("gateway is shutting down")
		}
		if r.deleting[server.Name] {
			return nil, nil, fmt.Errorf("registration is being deleted: %w", apierrors.ErrNotFound)
		}
		if err := m.sessionStartReady(ctx, server); err != nil {
			return nil, nil, err
		}
	}
	if m.sessionManager == nil {
		return ctx, func(error) {}, ctx.Err()
	}
	return m.sessionManager.beginStart(ctx, server)
}

func (m *MCPService) sessionStartReady(ctx context.Context, server *model.McpServer) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// A fence can be set before retirement reaches the session manager.
	// Check it without waiting for the registration gate held by retirement.
	if err := m.registrationReady(ctx, server.Name); err != nil {
		return err
	}
	if m.registration != nil && server.ID != 0 {
		// The caller may have loaded the model before a delete and recreate.
		var current model.McpServer
		err := m.db.WithContext(ctx).Select("id").Where("name = ?", server.Name).First(&current).Error
		if errors.Is(err, gorm.ErrRecordNotFound) || (err == nil && current.ID != server.ID) {
			return fmt.Errorf("registration changed: %w", apierrors.ErrNotFound)
		}
		if err != nil {
			return err
		}
	}
	return ctx.Err()
}

// isConnectionError checks if an error indicates a connection problem
// that would warrant invalidating a stateful session.
func isConnectionError(err error) bool {
	if err == nil {
		return false
	}

	errStr := strings.ToLower(err.Error())

	for _, pattern := range connectionErrorPatterns {
		if strings.Contains(errStr, pattern) {
			return true
		}
	}

	// Check for specific error types
	if errors.Is(err, transport.ErrSessionTerminated) ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.EPIPE) {
		return true
	}

	return false
}
