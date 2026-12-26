package mcp

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"testing"
	"time"

	"github.com/mark3labs/mcp-go/client"
	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/stretchr/testify/require"
)

type sessionEvents chan string

func (events sessionEvents) expect(t *testing.T, pattern string) {
	t.Helper()
	select {
	case event := <-events:
		require.True(t, regexp.MustCompile(`^\[SessionManager\] `+pattern+`$`).MatchString(event), "unexpected event %q", event)
	case <-time.After(2 * time.Second):
		t.Fatalf("missing event matching %s", pattern)
	}
}

func measureSessions(t *testing.T) (*SessionManager, sessionEvents) {
	sm := NewSessionManager(&SessionManagerConfig{IdleTimeoutSec: 1500})
	t.Cleanup(func() { _ = sm.Shutdown() })
	events := make(sessionEvents, 16)
	sm.logf = func(format string, args ...any) { events <- fmt.Sprintf(format, args...) }
	return sm, events
}

func TestSessionIdleMeasurements(t *testing.T) {
	sm, events := measureSessions(t)
	fixture := &registrationFixtureTransport{}
	sm.createSessionFunc = func(context.Context, *model.McpServer, int) (*client.Client, error) {
		return client.NewClient(fixture), nil
	}
	ctx := context.Background()
	server := &model.McpServer{Name: "pilot-playwright-0123456789abcdef0123456789abcdef"}
	acquire := func() *ManagedSession {
		t.Helper()
		s, err := sm.acquireManaged(ctx, server, sm.beginStart, nil)
		require.NoError(t, err)
		return s
	}
	s := acquire()
	events.expect(t, `event=open service=browser outcome=success latency_ms=\d+ cleanup_failed=false`)
	age := func(d time.Duration) {
		sm.mu.Lock()
		s.LastUsedAt = time.Now().Add(-d)
		sm.mu.Unlock()
	}
	age(26 * time.Minute)
	sm.cleanupIdleSessions()
	sm.release(acquire()) // An overlapping lease doesn't end an idle gap.
	sm.release(s)
	for _, minutes := range []time.Duration{4, 6, 26} {
		age(minutes * time.Minute)
		sm.release(acquire())
	}
	require.Empty(t, events)
	age(26 * time.Minute)
	sm.cleanupIdleSessions()
	events.expect(t, `event=close service=browser outcome=success reason=idle idle_ms=156\d{4} reuse_gaps=3 over_3m=3 over_5m=2 over_25m=1`)
	require.Equal(t, 1, fixture.closeCalls)
	require.NoError(t, sm.CloseSession(server.Name))
	require.Empty(t, events)
}

func TestSessionFailureMeasurements(t *testing.T) {
	sm, events := measureSessions(t)
	ctx := context.Background()
	server := &model.McpServer{Name: "private-registration"}
	fixture := &registrationFixtureTransport{closeErr: errors.New("private failure")}
	sm.createSessionFunc = func(context.Context, *model.McpServer, int) (*client.Client, error) {
		return client.NewClient(fixture), nil
	}
	s, err := sm.acquireManaged(ctx, server, sm.beginStart, nil)
	require.NoError(t, err)
	events.expect(t, `event=open service=other outcome=success latency_ms=\d+ cleanup_failed=false`)
	require.NoError(t, sm.InvalidateSessionIfMatch(server.Name, nil, "private mismatch"))
	require.ErrorIs(t, sm.InvalidateSessionIfMatch(server.Name, s.Client, "private reason"), fixture.closeErr)
	sm.release(s)
	events.expect(t, `event=close service=other outcome=error reason=invalidated idle_ms=0 reuse_gaps=0 over_3m=0 over_5m=0 over_25m=0`)
	require.ErrorIs(t, sm.CloseSession(server.Name), fixture.closeErr)
	require.Equal(t, 1, fixture.closeCalls)

	sm.createSessionFunc = func(context.Context, *model.McpServer, int) (*client.Client, error) {
		return nil, errors.New("private initialization details")
	}
	_, err = sm.GetOrCreateSession(ctx, &model.McpServer{Name: "context7"})
	require.Error(t, err)
	events.expect(t, `event=open service=docs outcome=error latency_ms=\d+ cleanup_failed=false`)
	require.Empty(t, events)
}

func TestSessionCanceledOpenMeasuresClientCleanup(t *testing.T) {
	sm, events := measureSessions(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	fixture := &registrationFixtureTransport{closeErr: errors.New("private cleanup failure")}
	sm.createSessionFunc = func(context.Context, *model.McpServer, int) (*client.Client, error) {
		cancel()
		return client.NewClient(fixture), nil
	}
	server := &model.McpServer{Name: "pilot-next-devtools-0123456789abcdef0123456789abcdef"}
	_, err := sm.GetOrCreateSession(ctx, server)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, err, fixture.closeErr)
	events.expect(t, `event=open service=devtools outcome=error latency_ms=\d+ cleanup_failed=true`)
	events.expect(t, `event=close service=devtools outcome=error reason=open_failed idle_ms=0 reuse_gaps=0 over_3m=0 over_5m=0 over_25m=0`)
	require.False(t, sm.HasSession(server.Name))
	require.Empty(t, events)
}
