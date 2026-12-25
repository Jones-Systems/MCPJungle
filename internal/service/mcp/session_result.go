package mcp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"syscall"

	"github.com/mark3labs/mcp-go/client"
	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/pkg/apierrors"
	"github.com/mcpjungle/mcpjungle/pkg/types"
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
}

// closeIfApplicable closes the session if it should be closed (stateless mode).
func (sr *sessionResult) closeIfApplicable() {
	if sr.shouldClose && sr.client != nil {
		sr.client.Close()
	}
}

// invalidateOnError checks if the error indicates a connection problem and
// invalidates the stateful session so the next call will create a fresh one.
// This should be called when a tool/prompt call fails with an error.
func (sr *sessionResult) invalidateOnError(err error) {
	if err == nil || sr.shouldClose || sr.sessionManager == nil {
		return // Nothing to invalidate for stateless sessions or no error
	}

	// Check if this looks like a connection error
	if isConnectionError(err) {
		sr.sessionManager.invalidateClient(sr.serverName, sr.client, err.Error())
	}
}

// registrationLaunch is one backend launch in progress for a call.
type registrationLaunch struct {
	cancel context.CancelFunc
	done   chan struct{}
}

// beginLaunch admits a launch for a ready server. The launch itself runs outside the gate, so a slow or
// hung server delays only its own callers. The caller must call finish once the launch has returned.
func (m *MCPService) beginLaunch(ctx context.Context, name string) (launchCtx context.Context, finish func(), err error) {
	r := m.registration
	if err := r.lock(ctx); err != nil {
		return nil, nil, err
	}
	defer r.unlock()
	if r.stopping {
		return nil, nil, fmt.Errorf("gateway is shutting down")
	}
	if r.deleting[name] {
		return nil, nil, fmt.Errorf("registration is being deleted: %w", apierrors.ErrNotFound)
	}
	if err := m.registrationReady(ctx, name); err != nil {
		return nil, nil, err
	}
	launch := &registrationLaunch{done: make(chan struct{})}
	// A successful SSE client keeps using this context, so only a drain or the caller's own context ends it.
	ctx, launch.cancel = context.WithCancel(ctx)
	r.launches.Store(launch, name)
	return ctx, func() {
		r.launches.Delete(launch)
		close(launch.done)
	}, nil
}

// drainLaunches cancels the launches in progress for name, or for every server if name is empty, and waits
// for them to return. The caller must first stop new ones: by fencing or deleting the name, or by stopping.
func (r *registrationCoordinator) drainLaunches(ctx context.Context, name string) error {
	var draining []*registrationLaunch
	r.launches.Range(func(key, value any) bool {
		if name == "" || value == name {
			launch := key.(*registrationLaunch)
			launch.cancel()
			draining = append(draining, launch)
		}
		return true
	})
	for _, launch := range draining {
		select {
		case <-launch.done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// getSession returns a session for the given MCP server.
// For stateful servers, it returns a persistent session from the SessionManager.
// For stateless servers, it creates a new session that should be closed after use.
func (m *MCPService) getSession(ctx context.Context, server *model.McpServer) (*sessionResult, error) {
	if m.registration != nil && m.registration.storage {
		launchCtx, finish, err := m.beginLaunch(ctx, server.Name)
		if err != nil {
			return nil, err
		}
		defer finish()
		ctx = launchCtx
	}
	if server.SessionMode == types.SessionModeStateful {
		// Use the session manager for stateful sessions
		mcpClient, err := m.sessionManager.GetOrCreateSession(ctx, server)
		if err != nil {
			return nil, err
		}
		return &sessionResult{
			client:         mcpClient,
			shouldClose:    false, // Don't close stateful sessions after each call
			serverName:     server.Name,
			sessionManager: m.sessionManager,
		}, nil
	}

	// Default: stateless mode - create a new session for each call
	mcpClient, err := createMcpServerConnectionWithDB(ctx, m.db, server, m.mcpServerInitReqTimeoutSec, true)
	if err != nil {
		return nil, err
	}
	return &sessionResult{
		client:      mcpClient,
		shouldClose: true, // Close stateless sessions after each call
	}, nil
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
	if errors.Is(err, io.EOF) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.EPIPE) {
		return true
	}

	return false
}
