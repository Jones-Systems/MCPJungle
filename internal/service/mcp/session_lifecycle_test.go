package mcp

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mark3labs/mcp-go/client"
	"github.com/mark3labs/mcp-go/client/transport"
	"github.com/mark3labs/mcp-go/server"
	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/pkg/apierrors"
	"github.com/mcpjungle/mcpjungle/pkg/types"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func TestSSEInitializationBoundsBothPhases(t *testing.T) {
	for _, phase := range []string{"endpoint", "initialize"} {
		t.Run(phase, func(t *testing.T) {
			t.Parallel()
			sse := server.NewSSEServer(server.NewMCPServer("upstream", "1"))
			streamClosed := make(chan struct{})
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					defer close(streamClosed)
					if phase == "endpoint" {
						w.Header().Set("Content-Type", "text/event-stream")
						w.WriteHeader(http.StatusOK)
						w.(http.Flusher).Flush()
						<-r.Context().Done()
						return
					}
				} else if phase == "initialize" {
					w.WriteHeader(http.StatusAccepted)
					return
				}
				sse.ServeHTTP(w, r)
			}))
			defer upstream.Close()

			s, err := model.NewSSEServer("slow", "", upstream.URL+"/sse", "", types.SessionModeStateful)
			require.NoError(t, err)
			sm := NewSessionManager(&SessionManagerConfig{InitReqTimeoutSec: 1})
			defer sm.Shutdown()
			// The caller deadline is only a fixture guard. The configured
			// timeout must expire first.
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, err = sm.GetOrCreateSession(ctx, s)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.NoError(t, ctx.Err())
			require.False(t, sm.HasSession(s.Name))
			select {
			case <-streamClosed:
			case <-ctx.Done():
				t.Fatal("the stalled stream remained open after the initialization timeout")
			}
		})
	}
}

func TestStatefulSSEOutlivesInitialCallerAndCancelsOnClose(t *testing.T) {
	sse := server.NewSSEServer(server.NewMCPServer("upstream", "1"))
	var streams atomic.Int32
	streamClosed := make(chan struct{}, 2)
	blockedRequest := make(chan struct{})
	unblockRequest := make(chan struct{})
	var blockNextRequest atomic.Bool
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			streams.Add(1)
			defer func() { streamClosed <- struct{}{} }()
		} else if blockNextRequest.Load() {
			close(blockedRequest)
			<-unblockRequest
			return
		}
		sse.ServeHTTP(w, r)
	}))
	defer upstream.Close()
	defer close(unblockRequest)

	record, err := model.NewSSEServer("shared", "", upstream.URL+"/sse", "", types.SessionModeStateful)
	require.NoError(t, err)
	sm := NewSessionManager(&SessionManagerConfig{InitReqTimeoutSec: 2})
	defer sm.Shutdown()
	m := &MCPService{sessionManager: sm}
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	firstCtx, cancelFirst := context.WithCancel(ctx)
	defer cancelFirst()

	first, err := m.getSession(firstCtx, record)
	require.NoError(t, err)
	first.closeIfApplicable()
	cancelFirst()

	next, err := m.getSession(ctx, record)
	require.NoError(t, err)
	defer next.closeIfApplicable()
	require.Same(t, first.client, next.client)
	require.NoError(t, next.client.Ping(ctx))
	require.EqualValues(t, 1, streams.Load())

	blockNextRequest.Store(true)
	pingDone := make(chan error, 1)
	go func() { pingDone <- next.client.Ping(ctx) }()
	select {
	case <-blockedRequest:
	case <-ctx.Done():
		t.Fatal("in-flight SSE request did not reach the upstream")
	}
	require.NoError(t, sm.CloseSession(record.Name))
	select {
	case err := <-pingDone:
		require.ErrorIs(t, err, context.Canceled)
	case <-ctx.Done():
		t.Fatal("closing the session did not cancel the upstream request")
	}
	select {
	case <-streamClosed:
	case <-ctx.Done():
		t.Fatal("closing the session did not end the SSE stream")
	}
}

func TestManagedSessionStartupYieldsRegistrationGateAndDrainsOnFence(t *testing.T) {
	m, db := registrationService(t)
	record, err := model.NewStdioServer("opening", "", "/fixture", nil, nil, types.SessionModeStateful)
	require.NoError(t, err)
	require.NoError(t, db.Create(record).Error)
	require.NoError(t, db.Create(&model.RegistrationLifecycle{Name: record.Name, ServerID: record.ID, State: "ready"}).Error)

	entered, canceled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(release) })
	defer releaseOnce()
	fixture := &registrationFixtureTransport{}
	m.sessionManager.createSessionFunc = func(ctx context.Context, s *model.McpServer, _ int) (*client.Client, error) {
		if s.Name != record.Name {
			return client.NewClient(&registrationFixtureTransport{}), nil
		}
		close(entered)
		<-ctx.Done()
		close(canceled)
		<-release
		return client.NewClient(fixture), nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	opened := make(chan error, 1)
	go func() {
		session, err := m.getSession(ctx, record)
		if session != nil {
			session.closeIfApplicable()
		}
		opened <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("startup did not enter fixture")
	}

	otherCtx, cancelOther := context.WithTimeout(ctx, time.Second)
	defer cancelOther()
	other, err := m.getSession(otherCtx, &model.McpServer{Name: "unrelated", SessionMode: types.SessionModeStateful})
	require.NoError(t, err)
	other.closeIfApplicable()

	retired := make(chan error, 1)
	go func() { retired <- m.DeregisterMcpServerContext(ctx, record.Name) }()
	select {
	case <-canceled:
	case <-ctx.Done():
		t.Fatal("retirement did not cancel startup")
	}
	select {
	case err := <-retired:
		t.Fatalf("retirement returned before the opening client was drained: %v", err)
	default:
	}
	releaseOnce()
	require.ErrorIs(t, <-opened, context.Canceled)
	require.NoError(t, <-retired)
	require.Equal(t, 1, fixture.closeCalls)
	require.False(t, m.sessionManager.HasSession(record.Name))
	_, err = m.getSession(ctx, record)
	require.ErrorIs(t, err, apierrors.ErrNotFound)
}

func TestManagedCloseFailureRetainedThroughConcurrentDeregistration(t *testing.T) {
	m, input, fixture := registrationSessionCleanupFixture(t)
	closeErr := errors.New("fixture close failed")
	fixture.closeErr = closeErr
	entered, release := make(chan struct{}), make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(release) })
	defer releaseOnce()
	notifyOnce := sync.OnceFunc(func() { close(entered) })
	fixture.afterClose = func() {
		notifyOnce()
		<-release
	}
	failing := m.sessionManager.sessions[input.Name].Client

	invalidated := make(chan error, 1)
	go func() {
		invalidated <- m.sessionManager.InvalidateSessionIfMatch(input.Name, failing, "connection lost")
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("invalidation never closed the failing client")
	}
	deregistered := make(chan error, 1)
	go func() { deregistered <- m.DeregisterMcpServerContext(ctx, input.Name) }()
	require.Eventually(t, func() bool {
		row, err := m.lifecycle(ctx, input.Name)
		return err == nil && row != nil && row.Fenced
	}, 3*time.Second, 10*time.Millisecond)
	releaseOnce()
	require.ErrorIs(t, <-invalidated, closeErr)
	require.ErrorIs(t, <-deregistered, closeErr)
	require.ErrorIs(t, m.sessionManager.CloseSession(input.Name), closeErr)
	require.Equal(t, 1, fixture.closeCalls)
	row, err := m.lifecycle(ctx, input.Name)
	require.NoError(t, err)
	require.True(t, row.CleanupPending)
}

func TestSessionInvalidationDistinguishesCallerCancellationAndMatchesClient(t *testing.T) {
	sm := NewSessionManager(&SessionManagerConfig{})
	defer sm.Shutdown()
	var fixtures []*registrationFixtureTransport
	sm.createSessionFunc = func(context.Context, *model.McpServer, int) (*client.Client, error) {
		f := &registrationFixtureTransport{}
		fixtures = append(fixtures, f)
		return client.NewClient(f), nil
	}
	m := &MCPService{sessionManager: sm}
	record := &model.McpServer{Name: "shared", SessionMode: types.SessionModeStateful}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	first, err := m.getSession(ctx, record)
	require.NoError(t, err)
	defer first.closeIfApplicable()
	cancel()
	first.invalidateOnError(fmt.Errorf("call: %w", context.Canceled))
	require.Zero(t, fixtures[0].closeCalls)

	old, err := m.getSession(context.Background(), record)
	require.NoError(t, err)
	defer old.closeIfApplicable()
	require.Same(t, old.client, first.client)
	old.invalidateOnError(fmt.Errorf("call: %w", transport.ErrSessionTerminated))
	require.Equal(t, 1, fixtures[0].closeCalls)

	fresh, err := m.getSession(context.Background(), record)
	require.NoError(t, err)
	defer fresh.closeIfApplicable()
	require.NotSame(t, old.client, fresh.client)
	old.invalidateOnError(errors.New("connection reset"))
	require.True(t, sm.HasSession(record.Name))
	require.Zero(t, fixtures[1].closeCalls)
}

func TestSessionReopensWhenServerIDChanges(t *testing.T) {
	sm := NewSessionManager(&SessionManagerConfig{})
	defer sm.Shutdown()
	var fixtures []*registrationFixtureTransport
	sm.createSessionFunc = func(context.Context, *model.McpServer, int) (*client.Client, error) {
		fixture := &registrationFixtureTransport{}
		fixtures = append(fixtures, fixture)
		return client.NewClient(fixture), nil
	}
	ctx := context.Background()
	first, err := sm.GetOrCreateSession(ctx, &model.McpServer{Model: gorm.Model{ID: 1}, Name: "shared"})
	require.NoError(t, err)
	replacement, err := sm.GetOrCreateSession(ctx, &model.McpServer{Model: gorm.Model{ID: 2}, Name: "shared"})
	require.NoError(t, err)
	require.NotSame(t, first, replacement)
	require.Equal(t, 1, fixtures[0].closeCalls)
	require.Zero(t, fixtures[1].closeCalls)
}

func TestIdleSweepRespectsActiveLeaseAndRefreshesOnRelease(t *testing.T) {
	sm := NewSessionManager(&SessionManagerConfig{IdleTimeoutSec: 30})
	defer sm.Shutdown()
	fixture := &registrationFixtureTransport{}
	sm.createSessionFunc = func(context.Context, *model.McpServer, int) (*client.Client, error) {
		return client.NewClient(fixture), nil
	}
	m := &MCPService{sessionManager: sm}
	record := &model.McpServer{Name: "shared", SessionMode: types.SessionModeStateful}
	session, err := m.getSession(context.Background(), record)
	require.NoError(t, err)
	defer session.closeIfApplicable()

	age := func() {
		sm.mu.Lock()
		defer sm.mu.Unlock()
		sm.sessions[record.Name].LastUsedAt = time.Now().Add(-time.Minute)
	}
	age()
	sm.cleanupIdleSessions()
	require.Zero(t, fixture.closeCalls)
	session.closeIfApplicable()
	sm.cleanupIdleSessions()
	require.Zero(t, fixture.closeCalls)
	age()
	sm.cleanupIdleSessions()
	require.Equal(t, 1, fixture.closeCalls)
	require.False(t, sm.HasSession(record.Name))
}
