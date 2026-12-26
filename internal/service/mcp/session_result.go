package mcp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"syscall"
	"time"

	"github.com/mark3labs/mcp-go/client"
	"github.com/mark3labs/mcp-go/client/transport"
	"github.com/mark3labs/mcp-go/mcp"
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

type sessionClient interface {
	CallTool(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error)
	GetPrompt(context.Context, mcp.GetPromptRequest) (*mcp.GetPromptResult, error)
	ReadResource(context.Context, mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error)
}

// A stateless client is reserved for one request. Send its RPC on the same
// context that retirement cancels, regardless of the context at the call site.
type statelessSessionClient struct {
	client *client.Client
	ctx    context.Context
}

func (s statelessSessionClient) CallTool(_ context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	if err := s.ctx.Err(); err != nil {
		return nil, err
	}
	return s.client.CallTool(s.ctx, req)
}

func (s statelessSessionClient) GetPrompt(_ context.Context, req mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
	if err := s.ctx.Err(); err != nil {
		return nil, err
	}
	return s.client.GetPrompt(s.ctx, req)
}

func (s statelessSessionClient) ReadResource(_ context.Context, req mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
	if err := s.ctx.Err(); err != nil {
		return nil, err
	}
	return s.client.ReadResource(s.ctx, req)
}

// sessionResult holds a client and the lease protecting its use.
type sessionResult struct {
	client         sessionClient
	closeStateless func()

	// For stateful sessions, these are used for reactive invalidation on errors
	sessionManager *SessionManager
	managed        *ManagedSession
	callCtx        context.Context
}

// closeIfApplicable closes a stateless session or releases a stateful lease.
func (sr *sessionResult) closeIfApplicable() {
	if sr.closeStateless != nil {
		sr.closeStateless()
		sr.closeStateless = nil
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
	if err == nil || sr.managed == nil {
		return // Nothing to invalidate for stateless sessions or no error
	}

	// The SSE SDK can report its own timeout string when its timer and the
	// caller deadline coincide, so also check the caller's context.
	if sr.callCtx != nil && sr.callCtx.Err() != nil && !errors.Is(err, transport.ErrSessionTerminated) {
		return
	}
	if isConnectionError(err) {
		_ = sr.sessionManager.InvalidateSessionIfMatch(sr.managed.ServerName, sr.managed.Client, err.Error())
	}
}

// getSession returns a session for the given MCP server.
// For stateful servers, it returns a persistent session from the SessionManager.
// For stateless servers, it creates a new session that should be closed after use.
func (m *MCPService) getSession(ctx context.Context, server *model.McpServer) (*sessionResult, error) {
	if server.SessionMode == types.SessionModeStateful {
		managed, err := m.sessionManager.acquireManaged(ctx, server, m.beginSessionStart, m.sessionStartReady)
		if err != nil {
			return nil, err
		}
		return &sessionResult{
			client:         managed.Client,
			sessionManager: m.sessionManager,
			managed:        managed,
			callCtx:        ctx,
		}, nil
	}

	openCtx, finish, err := m.beginSessionStart(ctx, server)
	if err != nil {
		return nil, err
	}
	mcpClient, err := createMcpServerConnectionWithLifetime(openCtx, openCtx, m.db, server, m.mcpServerInitReqTimeoutSec, true)
	if err != nil {
		finish(err)
		return nil, err
	}
	// Closing on cancellation also unblocks a stdio write that is already in progress.
	closer, stopClose := closeOnContext(openCtx, mcpClient)
	closeClient := func() error {
		stopClose()
		if err := closer.close(); err != nil {
			return &ConnectionCleanupError{Err: err}
		}
		return nil
	}
	// Publish the active lease under the same gate that writes registration fences.
	// The session manager can cancel it even after the handoff.
	unlock, err := m.lockReadyRegistration(openCtx, server)
	if err != nil {
		err = errors.Join(err, closeClient())
		finish(err)
		return nil, err
	}
	defer unlock()
	return &sessionResult{
		client:         statelessSessionClient{client: mcpClient, ctx: openCtx},
		closeStateless: func() { finish(closeClient()) },
	}, nil
}

func (m *MCPService) beginSessionStart(ctx context.Context, server *model.McpServer) (context.Context, func(error), error) {
	unlock, err := m.lockReadyRegistration(ctx, server)
	if err != nil {
		return nil, nil, err
	}
	defer unlock()
	if m.sessionManager == nil {
		openCtx, cancel := context.WithCancel(ctx)
		return openCtx, func(error) { cancel() }, nil
	}
	return m.sessionManager.beginStart(ctx, server)
}

func (m *MCPService) lockReadyRegistration(ctx context.Context, server *model.McpServer) (func(), error) {
	r := m.registration
	if r == nil {
		return func() {}, ctx.Err()
	}
	if err := r.lock(ctx); err != nil {
		return nil, err
	}
	if r.stopping {
		r.unlock()
		return nil, errors.New("gateway is shutting down")
	}
	if r.deleting[server.Name] {
		r.unlock()
		return nil, fmt.Errorf("registration is being deleted: %w", apierrors.ErrNotFound)
	}
	if err := m.sessionStartReady(ctx, server); err != nil {
		r.unlock()
		return nil, err
	}
	return r.unlock, nil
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
		err := m.db.WithContext(ctx).Select("id", "created_at").Where("name = ?", server.Name).First(&current).Error
		if errors.Is(err, gorm.ErrRecordNotFound) || (err == nil && !matchesRegistration(server, current.ID, current.CreatedAt)) {
			return fmt.Errorf("registration changed: %w", apierrors.ErrNotFound)
		}
		if err != nil {
			return err
		}
	}
	return ctx.Err()
}

func matchesRegistration(server *model.McpServer, id uint, createdAt time.Time) bool {
	return server.ID == 0 || (server.ID == id && (server.CreatedAt.IsZero() || server.CreatedAt.Equal(createdAt)))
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
