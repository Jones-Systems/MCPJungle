package mcp

import (
	"context"
	"errors"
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
	DefaultSessionIdleTimeoutSec = 3600

	sessionCleanupIntervalSec = 60
)

// ManagedSession represents a persistent connection to an MCP server.
type ManagedSession struct {
	ServerName      string
	ServerID        uint
	ServerCreatedAt time.Time
	Client          *client.Client
	CreatedAt       time.Time
	LastUsedAt      time.Time

	cancel   context.CancelFunc
	inFlight int              // guarded by SessionManager.mu
	gaps     sessionReuseGaps // guarded by SessionManager.mu
}

// Count only transitions from idle to busy. Report cumulative thresholds once
// at close so a busy session produces no per-request logs or unbounded history.
type sessionReuseGaps struct {
	total, over3m, over5m, over25m uint64
}

func (g *sessionReuseGaps) record(gap time.Duration) {
	g.total++
	if gap > 3*time.Minute {
		g.over3m++
	}
	if gap > 5*time.Minute {
		g.over5m++
	}
	if gap > 25*time.Minute {
		g.over25m++
	}
}

// The adapter appends a random 32-character lowercase hex suffix. Never use
// registration names, even truncated ones, as log fields.
func sessionService(name string) string {
	if name == "context7" {
		return "docs"
	}
	prefixLen := len(name) - 32
	if prefixLen <= 0 {
		return "other"
	}
	for _, c := range name[prefixLen:] {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return "other"
		}
	}
	switch name[:prefixLen] {
	case "pilot-playwright-":
		return "browser"
	case "pilot-next-devtools-":
		return "devtools"
	case "pilot-shadcn-":
		return "ui"
	default:
		return "other"
	}
}

func sessionOutcome(err error) string {
	if err != nil {
		return "error"
	}
	return "success"
}

type sessionCloseReason string

const (
	sessionRetired     sessionCloseReason = "retired"
	sessionInvalidated sessionCloseReason = "invalidated"
	sessionExpired     sessionCloseReason = "idle"
	sessionOpenFailed  sessionCloseReason = "open_failed"
)

func (sm *SessionManager) logSessionClose(name string, reason sessionCloseReason, err error, idle time.Duration, gaps sessionReuseGaps) {
	sm.logf("[SessionManager] event=close service=%s outcome=%s reason=%s idle_ms=%d reuse_gaps=%d over_3m=%d over_5m=%d over_25m=%d",
		sessionService(name), sessionOutcome(err), reason, idle/time.Millisecond, gaps.total, gaps.over3m, gaps.over5m, gaps.over25m)
}

type sessionStart struct {
	serverID        uint
	serverCreatedAt time.Time
	cancel          context.CancelFunc
	done            chan struct{}
}

type sessionTransition struct {
	done chan struct{}
	err  error // written before done is closed

	drainAllStarts bool // guarded by SessionManager.mu during retirement
}

var errRetrySessionOpen = errors.New("session opening caller canceled")

type pendingSessionClose struct {
	transition *sessionTransition
	cause      error
}

func (e *pendingSessionClose) Error() string {
	return "session retirement is still in progress: " + e.cause.Error()
}

func (e *pendingSessionClose) Unwrap() error { return e.cause }

type replacedManagedSession struct{ session *ManagedSession }

func (e *replacedManagedSession) Error() string {
	return "cached session belongs to a replaced registration"
}

type sessionAdmission func(context.Context, *model.McpServer) (context.Context, func(error), error)

// SessionManager caches stateful connections and tracks stateless calls until cleanup.
type SessionManager struct {
	mu sync.RWMutex

	sessions      map[string]*ManagedSession
	starts        map[string]map[*sessionStart]struct{}
	creating      map[string]*sessionTransition
	closing       map[string]*sessionTransition
	closeFailures map[string]error
	stopped       bool

	db                *gorm.DB
	idleTimeoutSec    int
	initReqTimeoutSec int
	cleanupDone       chan struct{}
	cleanupStopChan   chan struct{}
	logf              func(string, ...any)
	createSessionFunc func(ctx context.Context, s *model.McpServer, initReqTimeoutSec int) (*client.Client, error)
}

// SessionManagerConfig holds configuration for the SessionManager.
type SessionManagerConfig struct {
	// DB is used to load persisted upstream OAuth credentials.
	DB *gorm.DB

	// IdleTimeoutSec is the maximum idle time, or zero to disable idle cleanup.
	IdleTimeoutSec int

	// InitReqTimeoutSec is the timeout for MCP server initialization requests.
	InitReqTimeoutSec int
}

func NewSessionManager(cfg *SessionManagerConfig) *SessionManager {
	idleTimeout := cfg.IdleTimeoutSec
	if idleTimeout < 0 {
		idleTimeout = DefaultSessionIdleTimeoutSec
	}

	sm := &SessionManager{
		sessions:          make(map[string]*ManagedSession),
		starts:            make(map[string]map[*sessionStart]struct{}),
		creating:          make(map[string]*sessionTransition),
		closing:           make(map[string]*sessionTransition),
		closeFailures:     make(map[string]error),
		db:                cfg.DB,
		idleTimeoutSec:    idleTimeout,
		initReqTimeoutSec: cfg.InitReqTimeoutSec,
		cleanupStopChan:   make(chan struct{}),
		logf:              log.Printf,
	}
	return sm
}

// beginStart reserves an opening before the registration gate is released.
// Stateless calls keep this reservation through the RPC and connection cleanup.
func (sm *SessionManager) beginStart(ctx context.Context, server *model.McpServer) (context.Context, func(error), error) {
	name := server.Name
	sm.mu.Lock()
	defer sm.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if sm.stopped {
		return nil, nil, errors.New("session manager is shutting down")
	}
	if sm.closing[name] != nil {
		return nil, nil, fmt.Errorf("session for server %q is closing", name)
	}
	if err := sm.cleanupErrorLocked(name); err != nil {
		return nil, nil, err
	}

	openCtx, cancel := context.WithCancel(ctx)
	start := &sessionStart{
		serverID:        server.ID,
		serverCreatedAt: server.CreatedAt,
		cancel:          cancel,
		done:            make(chan struct{}),
	}
	if sm.starts[name] == nil {
		sm.starts[name] = make(map[*sessionStart]struct{})
	}
	sm.starts[name][start] = struct{}{}
	return openCtx, func(err error) {
		cancel()
		sm.mu.Lock()
		failed := sm.rememberCleanupFailureLocked(name, err)
		delete(sm.starts[name], start)
		if len(sm.starts[name]) == 0 {
			delete(sm.starts, name)
		}
		close(start.done)
		sm.mu.Unlock()
		if failed {
			sm.logf("[SessionManager] event=stateless_cleanup service=%s outcome=error", sessionService(name))
		}
	}, nil
}

// GetOrCreateSession returns the cached client. Request handlers use acquire
// and release to hold a session for the duration of their call.
func (sm *SessionManager) GetOrCreateSession(ctx context.Context, server *model.McpServer) (*client.Client, error) {
	session, err := sm.acquireManaged(ctx, server, sm.beginStart, nil)
	if err != nil {
		return nil, err
	}
	sm.release(session)
	return session.Client, nil
}

func (sm *SessionManager) acquireManaged(
	ctx context.Context,
	server *model.McpServer,
	admit sessionAdmission,
	checkReady func(context.Context, *model.McpServer) error,
) (*ManagedSession, error) {
	for {
		openCtx, finish, err := admit(ctx, server)
		if err != nil {
			return nil, err
		}
		session, err := sm.acquire(openCtx, server)
		if err == nil && checkReady != nil {
			if err = checkReady(openCtx, server); err != nil {
				sm.release(session)
				session = nil
			}
		}
		finish(nil) // acquire records initialization cleanup failures.
		if errors.Is(err, errRetrySessionOpen) {
			// Recheck admission before starting work on behalf of a surviving caller.
			continue
		}

		var replaced *replacedManagedSession
		if !errors.As(err, &replaced) {
			return session, err
		}
		// Retire the old client after releasing this opening, then recheck
		// admission so a concurrent fence cannot slip past the retry.
		err = sm.closeSession(ctx, server.Name, func(s *ManagedSession) bool { return s == replaced.session })
		if err != nil {
			return nil, err
		}
	}
}

func (sm *SessionManager) acquire(ctx context.Context, server *model.McpServer) (*ManagedSession, error) {
	name := server.Name
	for {
		sm.mu.Lock()
		if err := ctx.Err(); err != nil {
			sm.mu.Unlock()
			return nil, err
		}
		if err := sm.cleanupErrorLocked(name); err != nil {
			sm.mu.Unlock()
			return nil, err
		}
		if session := sm.sessions[name]; session != nil {
			if !matchesRegistration(server, session.ServerID, session.ServerCreatedAt) {
				sm.mu.Unlock()
				return nil, &replacedManagedSession{session: session}
			}
			now := time.Now()
			if session.inFlight == 0 {
				session.gaps.record(now.Sub(session.LastUsedAt))
			}
			session.inFlight++
			session.LastUsedAt = now
			sm.mu.Unlock()
			return session, nil
		}
		if pending := sm.creating[name]; pending != nil {
			sm.mu.Unlock()
			if err, _ := pending.wait(ctx); err != nil {
				return nil, err
			}
			continue
		}
		pending := &sessionTransition{done: make(chan struct{})}
		sm.creating[name] = pending
		sm.mu.Unlock()

		return sm.initialize(ctx, server, pending)
	}
}

func (sm *SessionManager) initialize(ctx context.Context, server *model.McpServer, pending *sessionTransition) (*ManagedSession, error) {
	sessionCtx, cancel := context.WithCancel(context.Background())
	session := &ManagedSession{
		ServerName: server.Name, ServerID: server.ID, ServerCreatedAt: server.CreatedAt, cancel: cancel,
	}
	var err error
	started := time.Now()
	if sm.createSessionFunc != nil {
		session.Client, err = sm.createSessionFunc(ctx, server, sm.initReqTimeoutSec)
	} else {
		session.Client, err = createMcpServerConnectionWithLifetime(ctx, sessionCtx, sm.db, server, sm.initReqTimeoutSec, true)
	}
	latency := time.Since(started)

	var cleanupFailed bool
	sm.mu.Lock()
	openerCanceled := ctx.Err()
	if err == nil {
		err = openerCanceled
	}
	if err != nil {
		sm.mu.Unlock()
		closeErr := session.close()
		if session.Client != nil {
			// Cancellation can win after the opener returns a live client.
			defer sm.logSessionClose(server.Name, sessionOpenFailed, closeErr, 0, sessionReuseGaps{})
		}
		err = errors.Join(err, closeErr)
		err = fmt.Errorf("failed to create session for server %q: %w", server.Name, err)
		sm.mu.Lock()
		cleanupFailed = sm.rememberCleanupFailureLocked(server.Name, err)
		session = nil
	} else {
		now := time.Now()
		session.CreatedAt, session.LastUsedAt = now, now
		session.inFlight = 1
		sm.sessions[server.Name] = session
		if sm.idleTimeoutSec > 0 && sm.cleanupDone == nil {
			sm.startCleanupRoutineLocked()
		}
	}
	pending.err = err
	if openerCanceled != nil && !sm.stopped && sm.closing[server.Name] == nil && sm.closeFailures[server.Name] == nil {
		pending.err = errRetrySessionOpen
	}
	delete(sm.creating, server.Name)
	close(pending.done)
	sm.mu.Unlock()
	sm.logf("[SessionManager] event=open service=%s outcome=%s latency_ms=%d cleanup_failed=%t",
		sessionService(server.Name), sessionOutcome(err), latency/time.Millisecond, cleanupFailed)
	return session, err
}

func (sm *SessionManager) release(session *ManagedSession) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	session.inFlight--
	session.LastUsedAt = time.Now()
}

func (s *ManagedSession) close() error {
	if s.cancel != nil {
		s.cancel()
	}
	if s.Client != nil {
		closer := registrationClientCloser{client: s.Client}
		if err := closer.close(); err != nil {
			return &ConnectionCleanupError{Err: err}
		}
	}
	return nil
}

func (sm *SessionManager) rememberCleanupFailureLocked(name string, err error) bool {
	var failure *ConnectionCleanupError
	if errors.As(err, &failure) {
		sm.closeFailures[name] = errors.Join(sm.closeFailures[name], failure.Err)
		return true
	}
	return false
}

func (t *sessionTransition) wait(ctx context.Context) (err error, completed bool) {
	select {
	case <-t.done:
		return t.err, true
	case <-ctx.Done():
		// Prefer a known outcome when completion and cancellation race.
		select {
		case <-t.done:
			return t.err, true
		default:
			return ctx.Err(), false
		}
	}
}

func (t *sessionTransition) waitForClose(ctx context.Context) error {
	err, completed := t.wait(ctx)
	if !completed {
		return &ConnectionCleanupError{Err: &pendingSessionClose{transition: t, cause: err}}
	}
	return err
}

// closeSession starts one retirement per name and shares its outcome with
// concurrent closers. A predicate limits retirement to the matching cached
// generation and is evaluated under the lock that protects session acquisition.
func (sm *SessionManager) closeSession(ctx context.Context, name string, shouldClose func(*ManagedSession) bool) error {
	return sm.closeSessionWithReason(ctx, name, sessionRetired, shouldClose)
}

func (sm *SessionManager) closeSessionWithReason(ctx context.Context, name string, reason sessionCloseReason, shouldClose func(*ManagedSession) bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if ctx.Done() == nil {
		sm.mu.Lock()
	} else {
		for !sm.mu.TryLock() {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(5 * time.Millisecond):
			}
		}
	}
	if err := ctx.Err(); err != nil {
		sm.mu.Unlock()
		return err
	}
	var generation *ManagedSession
	if shouldClose != nil {
		generation = sm.sessions[name]
		if generation == nil || !shouldClose(generation) {
			sm.mu.Unlock()
			return nil
		}
	}
	pending, err := sm.scheduleCloseLocked(name, generation, reason)
	sm.mu.Unlock()
	if pending == nil {
		return err
	}
	return pending.waitForClose(ctx)
}

// scheduleCloseLocked fences new leases immediately. Retirement continues even
// if a caller stops waiting for its outcome.
func (sm *SessionManager) scheduleCloseLocked(name string, generation *ManagedSession, reason sessionCloseReason) (*sessionTransition, error) {
	if pending := sm.closing[name]; pending != nil {
		if generation == nil && !pending.drainAllStarts {
			pending.drainAllStarts = true
			for start := range sm.starts[name] {
				start.cancel()
			}
		}
		return pending, nil
	}

	starts := sm.cancelStartsLocked(name, func(start *sessionStart) bool {
		return generation == nil ||
			(start.serverID == generation.ServerID && start.serverCreatedAt.Equal(generation.ServerCreatedAt))
	})
	if len(starts) == 0 && (sm.sessions[name] == nil || sm.closeFailures[name] != nil) {
		return nil, sm.cleanupErrorLocked(name)
	}

	pending := &sessionTransition{done: make(chan struct{}), drainAllStarts: generation == nil}
	sm.closing[name] = pending
	go sm.finishClose(name, pending, starts, reason)
	return pending, nil
}

func (sm *SessionManager) cancelStartsLocked(name string, matches func(*sessionStart) bool) []<-chan struct{} {
	var starts []<-chan struct{}
	for start := range sm.starts[name] {
		if matches(start) {
			start.cancel()
			starts = append(starts, start.done)
		}
	}
	return starts
}

func (sm *SessionManager) finishClose(name string, pending *sessionTransition, starts []<-chan struct{}, reason sessionCloseReason) {
	for _, done := range starts {
		<-done
	}

	var gaps sessionReuseGaps
	var idle time.Duration
	sm.mu.RLock()
	session := sm.sessions[name]
	if session != nil {
		gaps = session.gaps
		if session.inFlight == 0 && !session.LastUsedAt.IsZero() {
			idle = time.Since(session.LastUsedAt)
		}
	}
	sm.mu.RUnlock()
	var err error
	if session != nil {
		err = session.close()
	}

	sm.mu.Lock()
	if pending.drainAllStarts && len(sm.starts[name]) != 0 {
		// A name-wide close can widen the retirement while the client is closing.
		remaining := make([]<-chan struct{}, 0, len(sm.starts[name]))
		for start := range sm.starts[name] {
			remaining = append(remaining, start.done)
		}
		sm.mu.Unlock()
		for _, done := range remaining {
			<-done
		}
		sm.mu.Lock()
	}
	if err == nil {
		delete(sm.sessions, name)
	} else {
		sm.rememberCleanupFailureLocked(name, err)
	}
	pending.err = sm.cleanupErrorLocked(name)
	delete(sm.closing, name)
	close(pending.done)
	sm.mu.Unlock()
	if session != nil && session.Client != nil {
		sm.logSessionClose(name, reason, err, idle, gaps)
	}
}

func (sm *SessionManager) cleanupErrorLocked(name string) error {
	if err := sm.closeFailures[name]; err != nil {
		return &ConnectionCleanupError{Err: err}
	}
	return nil
}

func (sm *SessionManager) CloseSession(serverName string) error {
	return sm.closeSession(context.Background(), serverName, nil)
}

// CloseSessionForServer retires the cached session and drains starts for the specified server generation.
// A zero createdAt matches by server ID alone.
func (sm *SessionManager) CloseSessionForServer(serverName string, serverID uint, createdAt time.Time) error {
	matches := func(id uint, registeredAt time.Time) bool {
		return id == serverID && (createdAt.IsZero() || createdAt.Equal(registeredAt))
	}

	sm.mu.Lock()
	if session := sm.sessions[serverName]; session != nil && matches(session.ServerID, session.ServerCreatedAt) {
		pending, err := sm.scheduleCloseLocked(serverName, session, sessionRetired)
		sm.mu.Unlock()
		if pending != nil {
			return pending.waitForClose(context.Background())
		}
		return err
	}
	starts := sm.cancelStartsLocked(serverName, func(start *sessionStart) bool {
		return matches(start.serverID, start.serverCreatedAt)
	})
	sm.mu.Unlock()

	if len(starts) == 0 {
		return nil
	}
	for _, done := range starts {
		<-done
	}
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	return sm.cleanupErrorLocked(serverName)
}

func (sm *SessionManager) InvalidateSession(serverName string, _ string) error {
	return sm.closeSessionWithReason(context.Background(), serverName, sessionInvalidated, nil)
}

func (sm *SessionManager) InvalidateSessionIfMatch(serverName string, failingClient *client.Client, _ string) error {
	return sm.closeSessionWithReason(context.Background(), serverName, sessionInvalidated, func(session *ManagedSession) bool {
		return session.Client == failingClient
	})
}

func (sm *SessionManager) CloseAllSessions() error {
	return sm.closeAllSessions(context.Background())
}

func (sm *SessionManager) closeAllSessions(ctx context.Context) error {
	sm.mu.Lock()
	names := make(map[string]struct{}, len(sm.sessions))
	for name := range sm.sessions {
		names[name] = struct{}{}
	}
	for name := range sm.starts {
		names[name] = struct{}{}
	}
	for name := range sm.closing {
		names[name] = struct{}{}
	}
	for name := range sm.closeFailures {
		names[name] = struct{}{}
	}

	// Schedule all retirements before spending the caller's deadline on any one.
	retirements := make(map[string]*sessionTransition, len(names))
	var err error
	for name := range names {
		pending, closeErr := sm.scheduleCloseLocked(name, nil, sessionRetired)
		if closeErr != nil {
			err = errors.Join(err, fmt.Errorf("close session for server %q: %w", name, closeErr))
		}
		if pending != nil {
			retirements[name] = pending
		}
	}
	sm.mu.Unlock()

	for name, pending := range retirements {
		if closeErr := pending.waitForClose(ctx); closeErr != nil {
			err = errors.Join(err, fmt.Errorf("close session for server %q: %w", name, closeErr))
		}
	}
	return err
}

func (sm *SessionManager) Shutdown() error {
	return sm.shutdown(context.Background())
}

func (sm *SessionManager) shutdown(ctx context.Context) error {
	sm.mu.Lock()
	if !sm.stopped {
		sm.stopped = true
		close(sm.cleanupStopChan)
	}
	cleanupDone := sm.cleanupDone
	sm.mu.Unlock()
	err := sm.closeAllSessions(ctx)
	if cleanupDone != nil {
		select {
		case <-cleanupDone:
		case <-ctx.Done():
			err = errors.Join(err, ctx.Err())
		}
	}
	return err
}

func (sm *SessionManager) HasSession(serverName string) bool {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	_, exists := sm.sessions[serverName]
	return exists
}

func (sm *SessionManager) SessionCount() int {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	return len(sm.sessions)
}

func (sm *SessionManager) startCleanupRoutineLocked() {
	done := make(chan struct{})
	sm.cleanupDone = done
	ticker := time.NewTicker(time.Duration(sessionCleanupIntervalSec) * time.Second)
	go func() {
		defer close(done)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				sm.cleanupIdleSessions()
			case <-sm.cleanupStopChan:
				return
			}
		}
	}()
}

func (sm *SessionManager) cleanupIdleSessions() {
	if sm.idleTimeoutSec == 0 {
		return
	}
	now := time.Now()
	threshold := time.Duration(sm.idleTimeoutSec) * time.Second
	sm.mu.RLock()
	var expired []string
	for name, session := range sm.sessions {
		if session.inFlight == 0 && now.Sub(session.LastUsedAt) > threshold {
			expired = append(expired, name)
		}
	}
	sm.mu.RUnlock()
	for _, name := range expired {
		_ = sm.closeSessionWithReason(context.Background(), name, sessionExpired, func(s *ManagedSession) bool {
			return s.inFlight == 0 && len(sm.starts[name]) == 0 && now.Sub(s.LastUsedAt) > threshold
		})
	}
}

func createMcpServerConnectionWithDB(
	ctx context.Context,
	db *gorm.DB,
	s *model.McpServer,
	initReqTimeoutSec int,
	useStoredUpstreamAuth bool,
) (*client.Client, error) {
	return createMcpServerConnectionWithLifetime(ctx, ctx, db, s, initReqTimeoutSec, useStoredUpstreamAuth)
}

func createMcpServerConnectionWithLifetime(
	ctx, lifetime context.Context,
	db *gorm.DB,
	s *model.McpServer,
	initReqTimeoutSec int,
	useStoredUpstreamAuth bool,
) (*client.Client, error) {
	switch s.Transport {
	case types.TransportStreamableHTTP:
		return createHTTPMcpServerConn(ctx, db, s, initReqTimeoutSec, useStoredUpstreamAuth)
	case types.TransportSSE:
		return createSSEMcpServerConn(ctx, lifetime, db, s, initReqTimeoutSec, useStoredUpstreamAuth)
	case types.TransportStdio:
		return runStdioServer(ctx, s, initReqTimeoutSec)
	default:
		return nil, fmt.Errorf("unsupported transport type: %s", s.Transport)
	}
}
