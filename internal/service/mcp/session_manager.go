package mcp

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/mark3labs/mcp-go/client"
	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/pkg/types"
	"gorm.io/gorm"
)

const (
	// DefaultSessionIdleTimeoutSec is the default idle timeout for stateful sessions in seconds.
	// Sessions that are idle for longer than this duration will be closed.
	DefaultSessionIdleTimeoutSec = 3600 // 1 hour

	// sessionCleanupIntervalSec is the interval at which the session manager checks for idle sessions.
	sessionCleanupIntervalSec = 60 // 1 minute
)

// ManagedSession represents a persistent connection to an MCP server.
type ManagedSession struct {
	ServerName string
	Client     *client.Client
	CreatedAt  time.Time
	LastUsedAt time.Time
}

// SessionManager manages persistent connections to MCP servers configured in stateful mode.
type SessionManager struct {
	mu       sync.RWMutex
	sessions map[string]*ManagedSession // key: server name
	// busy holds the servers whose session is being created or closed. That work can take as long as
	// the server does, so it runs without mu and keeps only its own server's callers waiting.
	busy map[string]chan struct{}

	idleTimeoutSec    int
	initReqTimeoutSec int
	cleanupTicker     *time.Ticker
	cleanupStopChan   chan struct{}
	createSessionFunc func(ctx context.Context, s *model.McpServer, initReqTimeoutSec int) (*client.Client, error)
}

// SessionManagerConfig holds configuration for the SessionManager.
type SessionManagerConfig struct {
	// DB is the database handle used when new sessions need to load persisted
	// upstream OAuth credentials during connection setup.
	DB *gorm.DB

	// IdleTimeoutSec is the idle timeout in seconds for stateful sessions.
	// Sessions idle for longer than this will be closed.
	// If set to 0, sessions will never be closed due to inactivity.
	IdleTimeoutSec int

	// InitReqTimeoutSec is the timeout for MCP server initialization requests.
	InitReqTimeoutSec int
}

// NewSessionManager creates a new SessionManager instance.
func NewSessionManager(cfg *SessionManagerConfig) *SessionManager {
	idleTimeout := cfg.IdleTimeoutSec
	if idleTimeout < 0 {
		idleTimeout = DefaultSessionIdleTimeoutSec
	}

	sm := &SessionManager{
		sessions:          make(map[string]*ManagedSession),
		busy:              make(map[string]chan struct{}),
		idleTimeoutSec:    idleTimeout,
		initReqTimeoutSec: cfg.InitReqTimeoutSec,
		cleanupStopChan:   make(chan struct{}),
		createSessionFunc: func(ctx context.Context, s *model.McpServer, initReqTimeoutSec int) (*client.Client, error) {
			return createMcpServerConnectionWithDB(ctx, cfg.DB, s, initReqTimeoutSec, true)
		},
	}

	// Start cleanup goroutine if idle timeout is enabled
	if idleTimeout > 0 {
		sm.startCleanupRoutine()
	}

	return sm
}

// acquire waits until no other goroutine is creating or closing the server's session, then reserves it.
func (sm *SessionManager) acquire(ctx context.Context, serverName string) error {
	for {
		sm.mu.Lock()
		done, busy := sm.busy[serverName]
		if !busy {
			sm.busy[serverName] = make(chan struct{})
			sm.mu.Unlock()
			return nil
		}
		sm.mu.Unlock()
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// release ends a reservation made by acquire.
func (sm *SessionManager) release(serverName string) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	close(sm.busy[serverName])
	delete(sm.busy, serverName)
}

// useSession returns the server's existing session, if any, and records that it was used.
func (sm *SessionManager) useSession(serverName string) (*client.Client, bool) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	session, exists := sm.sessions[serverName]
	if !exists {
		return nil, false
	}
	session.LastUsedAt = time.Now()
	return session.Client, true
}

// GetOrCreateSession returns an existing session for the server or creates a new one.
// This method should only be called for servers with SessionMode set to stateful.
func (sm *SessionManager) GetOrCreateSession(ctx context.Context, server *model.McpServer) (*client.Client, error) {
	if err := sm.acquire(ctx, server.Name); err != nil {
		return nil, err
	}
	defer sm.release(server.Name)

	// Check if we have an existing session
	if mcpClient, exists := sm.useSession(server.Name); exists {
		return mcpClient, nil
	}

	// Create a new session
	mcpClient, err := sm.createSessionFunc(ctx, server, sm.initReqTimeoutSec)
	if err != nil {
		return nil, fmt.Errorf("failed to create session for server '%s': %w", server.Name, err)
	}

	sm.mu.Lock()
	sm.sessions[server.Name] = &ManagedSession{
		ServerName: server.Name,
		Client:     mcpClient,
		CreatedAt:  time.Now(),
		LastUsedAt: time.Now(),
	}
	sm.mu.Unlock()

	log.Printf("[SessionManager] Created new stateful session for server '%s'", server.Name)

	return mcpClient, nil
}

// closeSession closes and removes the server's session if it still satisfies matches.
// It waits for a session that is being created, so that session cannot outlive the close.
func (sm *SessionManager) closeSession(serverName string, matches func(*ManagedSession) bool) bool {
	_ = sm.acquire(context.Background(), serverName) // cannot fail without a deadline
	defer sm.release(serverName)

	sm.mu.RLock()
	session, exists := sm.sessions[serverName]
	matched := exists && matches(session)
	sm.mu.RUnlock()
	if !matched {
		return false
	}

	if session.Client != nil {
		if err := session.Client.Close(); err != nil {
			log.Printf("[SessionManager] Error closing session for server '%s': %v", serverName, err)
		}
	}
	sm.mu.Lock()
	delete(sm.sessions, serverName)
	sm.mu.Unlock()
	return true
}

// CloseSession closes and removes the session for the given server.
func (sm *SessionManager) CloseSession(serverName string) {
	if sm.closeSession(serverName, func(*ManagedSession) bool { return true }) {
		log.Printf("[SessionManager] Closed session for server '%s'", serverName)
	}
}

// InvalidateSession closes and removes a session due to a detected error.
// This is called reactively when a connection error is detected during a tool call.
// The next call to GetOrCreateSession will create a fresh session.
func (sm *SessionManager) InvalidateSession(serverName string, reason string) {
	if sm.closeSession(serverName, func(*ManagedSession) bool { return true }) {
		log.Printf("[SessionManager] Invalidated unhealthy session for server '%s': %s", serverName, reason)
	}
}

// invalidateClient invalidates the server's session only while it still uses the client that failed.
// Calls that shared a lost connection fail together, and the slower ones must not close its replacement.
func (sm *SessionManager) invalidateClient(serverName string, failed *client.Client, reason string) {
	if sm.closeSession(serverName, func(session *ManagedSession) bool { return session.Client == failed }) {
		log.Printf("[SessionManager] Invalidated unhealthy session for server '%s': %s", serverName, reason)
	}
}

// CloseAllSessions closes all managed sessions.
// This should be called when the MCPJungle server is shutting down.
func (sm *SessionManager) CloseAllSessions() {
	sm.mu.RLock()
	names := make([]string, 0, len(sm.sessions)+len(sm.busy))
	for name := range sm.sessions {
		names = append(names, name)
	}
	for name := range sm.busy {
		names = append(names, name)
	}
	sm.mu.RUnlock()

	for _, name := range names {
		sm.CloseSession(name)
	}

	log.Printf("[SessionManager] Closed all sessions")
}

// Shutdown stops the cleanup routine and closes all sessions.
func (sm *SessionManager) Shutdown() {
	// Stop the cleanup routine
	if sm.cleanupTicker != nil {
		close(sm.cleanupStopChan)
	}

	// Close all sessions
	sm.CloseAllSessions()
}

// HasSession returns true if a session exists for the given server.
func (sm *SessionManager) HasSession(serverName string) bool {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	_, exists := sm.sessions[serverName]
	return exists
}

// SessionCount returns the number of active sessions.
func (sm *SessionManager) SessionCount() int {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	return len(sm.sessions)
}

// startCleanupRoutine starts a background goroutine that periodically cleans up idle sessions.
func (sm *SessionManager) startCleanupRoutine() {
	sm.cleanupTicker = time.NewTicker(time.Duration(sessionCleanupIntervalSec) * time.Second)

	go func() {
		for {
			select {
			case <-sm.cleanupTicker.C:
				sm.cleanupIdleSessions()
			case <-sm.cleanupStopChan:
				sm.cleanupTicker.Stop()
				return
			}
		}
	}()
}

// cleanupIdleSessions closes sessions that have been idle for longer than the idle timeout.
func (sm *SessionManager) cleanupIdleSessions() {
	if sm.idleTimeoutSec == 0 {
		return // No timeout configured
	}

	idleThreshold := time.Duration(sm.idleTimeoutSec) * time.Second
	idle := func(session *ManagedSession) bool { return time.Since(session.LastUsedAt) > idleThreshold }

	var names []string
	sm.mu.RLock()
	for name, session := range sm.sessions {
		if idle(session) {
			names = append(names, name)
		}
	}
	sm.mu.RUnlock()

	for _, name := range names {
		if sm.closeSession(name, idle) {
			log.Printf("[SessionManager] Closed idle session for server '%s'", name)
		}
	}
}

func createMcpServerConnectionWithDB(
	ctx context.Context,
	db *gorm.DB,
	s *model.McpServer,
	initReqTimeoutSec int,
	useStoredUpstreamAuth bool,
) (*client.Client, error) {
	switch s.Transport {
	case types.TransportStreamableHTTP:
		return createHTTPMcpServerConn(ctx, db, s, initReqTimeoutSec, useStoredUpstreamAuth)
	case types.TransportSSE:
		return createSSEMcpServerConn(ctx, db, s, useStoredUpstreamAuth)
	case types.TransportStdio:
		return runStdioServer(ctx, s, initReqTimeoutSec)
	default:
		return nil, fmt.Errorf("unsupported transport type: %s", s.Transport)
	}
}
