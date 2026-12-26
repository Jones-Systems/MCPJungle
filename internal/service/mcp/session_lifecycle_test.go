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
	protocol "github.com/mark3labs/mcp-go/mcp"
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
	require.NoError(t, next.managed.Client.Ping(ctx))
	require.EqualValues(t, 1, streams.Load())

	blockNextRequest.Store(true)
	pingDone := make(chan error, 1)
	go func() { pingDone <- next.managed.Client.Ping(ctx) }()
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

func TestRegistrationCloseDistinguishesCancellationAfterScheduling(t *testing.T) {
	m, input, fixture := registrationSessionCleanupFixture(t)
	sm := m.sessionManager
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	canceledCtx, cancelBeforeClose := context.WithCancel(ctx)
	cancelBeforeClose()
	err := m.closeRegistrationSession(canceledCtx, input.Name)
	require.Equal(t, context.Canceled, err)
	var registrationErr *registrationSessionCloseError
	require.NotErrorAs(t, err, &registrationErr)
	require.True(t, sm.HasSession(input.Name))

	closing, releaseClose := make(chan struct{}), make(chan struct{})
	unblockClose := sync.OnceFunc(func() { close(releaseClose) })
	defer func() {
		unblockClose()
		require.NoError(t, m.ShutdownWithError(ctx))
	}()
	fixture.afterClose = func() {
		close(closing)
		<-releaseClose
	}
	lease, finish, err := sm.beginStart(ctx, &model.McpServer{Name: input.Name})
	require.NoError(t, err)
	releaseLease := sync.OnceFunc(func() { finish(nil) })
	defer releaseLease()

	retireCtx, cancelRetire := context.WithCancel(ctx)
	defer cancelRetire()
	retired := make(chan error, 1)
	go func() { retired <- m.DeregisterMcpServerContext(retireCtx, input.Name) }()
	select {
	case <-lease.Done():
	case <-ctx.Done():
		t.Fatal("retirement did not cancel the lease")
	}
	releaseLease()
	select {
	case <-closing:
	case <-ctx.Done():
		t.Fatal("retirement did not begin closing the client")
	}
	cancelRetire()
	select {
	case err = <-retired:
	case <-ctx.Done():
		t.Fatal("retirement did not return after cancellation")
	}
	var cleanupErr *ConnectionCleanupError
	require.ErrorIs(t, err, context.Canceled)
	require.NotEqual(t, context.Canceled, err)
	require.NotErrorAs(t, err, &registrationErr)
	require.NotErrorAs(t, err, &cleanupErr)
	row, err := m.lifecycle(ctx, input.Name)
	require.NoError(t, err)
	require.NotNil(t, row)
	require.True(t, row.Fenced)
	require.True(t, row.CleanupPending)
}

func TestCloseSessionForServerMatchesCachedGeneration(t *testing.T) {
	const name, id = "replaced", 42
	createdAt := time.Unix(2000, 0)
	for _, test := range []struct {
		name      string
		serverID  uint
		createdAt time.Time
		closes    int
	}{
		{name: "different ID", serverID: id - 1, createdAt: createdAt},
		{name: "reused ID", serverID: id, createdAt: createdAt.Add(-time.Second)},
		{name: "matching generation", serverID: id, createdAt: createdAt, closes: 1},
		{name: "ID alone", serverID: id, closes: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			sm := NewSessionManager(&SessionManagerConfig{})
			defer sm.Shutdown()
			fixture := &registrationFixtureTransport{}
			sm.sessions[name] = &ManagedSession{
				ServerName: name, ServerID: id, ServerCreatedAt: createdAt, Client: client.NewClient(fixture),
			}

			require.NoError(t, sm.CloseSessionForServer(name, test.serverID, test.createdAt))
			require.Equal(t, test.closes, fixture.closeCalls)
			require.Equal(t, test.closes == 0, sm.HasSession(name))
		})
	}
}

func TestCloseSessionForServerLeavesReplacementStartRunning(t *testing.T) {
	const name, oldID = "replaced", 41
	createdAt := time.Unix(2000, 0)
	for _, replacementID := range []uint{42, oldID} {
		t.Run(fmt.Sprintf("replacement ID %d", replacementID), func(t *testing.T) {
			sm := NewSessionManager(&SessionManagerConfig{})
			defer sm.Shutdown()
			m := &MCPService{sessionManager: sm}
			fixture := &registrationFixtureTransport{}
			sm.sessions[name] = &ManagedSession{
				ServerName: name, ServerID: oldID, ServerCreatedAt: createdAt, Client: client.NewClient(fixture),
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			old := &model.McpServer{Name: name, Model: gorm.Model{ID: oldID, CreatedAt: createdAt}}
			oldCtx, finishOld, err := m.beginSessionStart(ctx, old)
			require.NoError(t, err)
			releaseOld := sync.OnceFunc(func() { finishOld(nil) })
			defer releaseOld()
			replacement := &model.McpServer{
				Name: name, SessionMode: types.SessionModeStateless,
				Model: gorm.Model{ID: replacementID, CreatedAt: createdAt.Add(time.Second)},
			}
			callCtx, finishCall, err := m.beginSessionStart(ctx, replacement)
			require.NoError(t, err)
			defer finishCall(nil)

			closed := make(chan error, 1)
			go func() { closed <- sm.CloseSessionForServer(name, oldID, createdAt) }()
			select {
			case <-oldCtx.Done():
				require.ErrorIs(t, oldCtx.Err(), context.Canceled)
			case <-ctx.Done():
				t.Fatal("retirement did not cancel the old reservation")
			}
			require.True(t, sm.HasSession(name), "retirement must wait for the old reservation")
			releaseOld()
			select {
			case err = <-closed:
				require.NoError(t, err)
			case <-callCtx.Done():
				t.Fatalf("retirement canceled or waited for the replacement reservation: %v", callCtx.Err())
			}
			require.NoError(t, callCtx.Err())
			require.False(t, sm.HasSession(name))
			require.Equal(t, 1, fixture.closeCalls)
		})
	}
}

func TestCloseSessionForServerDrainsStatelessGeneration(t *testing.T) {
	const name, oldID, replacementID = "replaced", 41, 42
	createdAt := time.Unix(2000, 0)
	replacementCreatedAt := createdAt.Add(time.Second)
	for _, test := range []struct {
		name              string
		cachedReplacement bool
	}{
		{name: "no cached client"},
		{name: "replacement cached", cachedReplacement: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			sm := NewSessionManager(&SessionManagerConfig{})
			defer sm.Shutdown()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			old := &model.McpServer{
				Name: name, SessionMode: types.SessionModeStateless,
				Model: gorm.Model{ID: oldID, CreatedAt: createdAt},
			}
			oldCtx, finishOld, err := sm.beginStart(ctx, old)
			require.NoError(t, err)
			releaseOld := sync.OnceFunc(func() { finishOld(nil) })
			defer releaseOld()

			replacement := &model.McpServer{Name: name, Model: gorm.Model{ID: replacementID, CreatedAt: replacementCreatedAt}}
			replacementCtx, finishReplacement, err := sm.beginStart(ctx, replacement)
			require.NoError(t, err)
			defer finishReplacement(nil)
			fixture := &registrationFixtureTransport{}
			var cached *ManagedSession
			if test.cachedReplacement {
				cached = &ManagedSession{
					ServerName: name, ServerID: replacementID, ServerCreatedAt: replacementCreatedAt, Client: client.NewClient(fixture),
				}
				sm.sessions[name] = cached
			}

			closed := make(chan error, 1)
			go func() { closed <- sm.CloseSessionForServer(name, oldID, createdAt) }()
			select {
			case <-oldCtx.Done():
				require.ErrorIs(t, oldCtx.Err(), context.Canceled)
			case err := <-closed:
				t.Fatalf("retirement returned before canceling and draining the old stateless reservation: %v", err)
			case <-ctx.Done():
				t.Fatal("retirement did not cancel the old stateless reservation")
			}
			select {
			case err := <-closed:
				t.Fatalf("retirement returned before old stateless cleanup completed: %v", err)
			default:
			}
			releaseOld()
			select {
			case err := <-closed:
				require.NoError(t, err)
			case <-ctx.Done():
				t.Fatal("retirement did not finish after old stateless cleanup completed")
			}
			require.NoError(t, replacementCtx.Err())
			require.Same(t, cached, sm.sessions[name])
			require.Zero(t, fixture.closeCalls)
		})
	}
}

func TestNameWideCloseDrainsReplacementStartDuringGenerationClose(t *testing.T) {
	const name = "replaced"
	createdAt := time.Unix(2000, 0)
	sm := NewSessionManager(&SessionManagerConfig{})
	defer sm.Shutdown()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	closing, release := make(chan struct{}), make(chan struct{})
	releaseClose := sync.OnceFunc(func() { close(release) })
	defer releaseClose()
	fixture := &registrationSessionCleanupTransport{afterClose: func() {
		close(closing)
		<-release
	}}
	sm.sessions[name] = &ManagedSession{
		ServerName: name, ServerID: 41, ServerCreatedAt: createdAt, Client: client.NewClient(fixture),
	}
	replacement := &model.McpServer{Name: name, Model: gorm.Model{ID: 42, CreatedAt: createdAt.Add(time.Second)}}
	callCtx, finishCall, err := sm.beginStart(ctx, replacement)
	require.NoError(t, err)
	cleanupErr := errors.New("replacement cleanup failed")
	releaseCall := sync.OnceFunc(func() { finishCall(&ConnectionCleanupError{Err: cleanupErr}) })
	defer releaseCall()

	closed := make(chan error, 1)
	go func() { closed <- sm.CloseSessionForServer(name, 41, createdAt) }()
	select {
	case <-closing:
		require.NoError(t, callCtx.Err())
	case <-callCtx.Done():
		t.Fatalf("generation retirement did not start closing the old client: %v", callCtx.Err())
	}
	allClosed := make(chan error, 1)
	go func() { allClosed <- sm.CloseAllSessions() }()
	select {
	case <-callCtx.Done():
		require.ErrorIs(t, callCtx.Err(), context.Canceled)
	case <-ctx.Done():
		t.Fatal("name-wide retirement did not cancel the replacement reservation")
	}
	releaseClose()
	releaseCall()
	select {
	case err = <-allClosed:
		require.ErrorIs(t, err, cleanupErr)
	case <-ctx.Done():
		t.Fatal("name-wide retirement did not finish")
	}
	require.ErrorIs(t, <-closed, cleanupErr)
	require.Equal(t, 1, fixture.closeCalls)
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

func TestSessionRejectsReusedRegistrationID(t *testing.T) {
	m, db := registrationService(t)
	old, err := model.NewStdioServer("reused", "", "fixture", nil, nil, types.SessionModeStateful)
	require.NoError(t, err)
	old.CreatedAt = time.Now().Add(-time.Hour).UTC()
	require.NoError(t, db.Create(old).Error)

	var created []*registrationFixtureTransport
	m.sessionManager.createSessionFunc = func(context.Context, *model.McpServer, int) (*client.Client, error) {
		fixture := &registrationFixtureTransport{}
		created = append(created, fixture)
		return client.NewClient(fixture), nil
	}
	ctx := context.Background()
	first, err := m.sessionManager.GetOrCreateSession(ctx, old)
	require.NoError(t, err)
	require.NoError(t, db.Unscoped().Delete(old).Error)
	replacement := *old
	replacement.CreatedAt = old.CreatedAt.Add(time.Minute)
	require.NoError(t, db.Create(&replacement).Error) // Explicitly reproduce SQLite primary key reuse.

	_, err = m.getSession(ctx, old)
	require.ErrorIs(t, err, apierrors.ErrNotFound)
	fresh, err := m.getSession(ctx, &replacement)
	require.NoError(t, err)
	defer fresh.closeIfApplicable()
	require.NotSame(t, first, fresh.client)
	require.Len(t, created, 2)
	require.Equal(t, 1, created[0].closeCalls)
}

type observedSessionWait struct {
	context.Context
	waiting func()
}

func (ctx observedSessionWait) Done() <-chan struct{} {
	ctx.waiting()
	return ctx.Context.Done()
}

func TestStatefulWaiterRetriesAfterOpeningCallerCancels(t *testing.T) {
	sm := NewSessionManager(&SessionManagerConfig{})
	defer sm.Shutdown()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	firstCtx, cancelFirst := context.WithCancel(ctx)
	defer cancelFirst()
	entered, waiting := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	sm.createSessionFunc = func(ctx context.Context, _ *model.McpServer, _ int) (*client.Client, error) {
		if calls.Add(1) == 1 {
			close(entered)
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return client.NewClient(&registrationFixtureTransport{}), nil
	}
	record := &model.McpServer{Name: "shared", SessionMode: types.SessionModeStateful}
	opener := make(chan error, 1)
	go func() {
		_, err := sm.GetOrCreateSession(firstCtx, record)
		opener <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("the first request did not begin initialization")
	}
	observeWait := sync.OnceFunc(func() { close(waiting) })
	admit := func(ctx context.Context, record *model.McpServer) (context.Context, func(error), error) {
		openCtx, finish, err := sm.beginStart(ctx, record)
		return observedSessionWait{Context: openCtx, waiting: observeWait}, finish, err
	}
	waiter := make(chan error, 1)
	go func() {
		session, err := sm.acquireManaged(ctx, record, admit, nil)
		if session != nil {
			sm.release(session)
		}
		waiter <- err
	}()
	select {
	case <-waiting:
	case <-ctx.Done():
		t.Fatal("the second caller did not wait for the shared initialization")
	}
	cancelFirst()
	require.ErrorIs(t, <-opener, context.Canceled)
	require.NoError(t, <-waiter)
	require.EqualValues(t, 2, calls.Load())
}

func TestStatelessHandoffStaysLeasedUntilCleanup(t *testing.T) {
	upstream := server.NewMCPServer("upstream", "1")
	var calls atomic.Int32
	upstream.AddTool(protocol.NewTool("count"), func(context.Context, protocol.CallToolRequest) (*protocol.CallToolResult, error) {
		calls.Add(1)
		return protocol.NewToolResultText("called"), nil
	})
	httpServer := httptest.NewServer(server.NewStreamableHTTPServer(upstream))
	defer httpServer.Close()
	m, db := registrationService(t)
	record, err := model.NewStreamableHTTPServer("stateless", "", httpServer.URL, "", nil, types.SessionModeStateless)
	require.NoError(t, err)
	require.NoError(t, db.Create(record).Error)
	require.NoError(t, db.Create(&model.RegistrationLifecycle{Name: record.Name, ServerID: record.ID, State: "ready"}).Error)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	session, err := m.getSession(ctx, record)
	require.NoError(t, err)
	closeSession := sync.OnceFunc(session.closeIfApplicable)
	defer closeSession()

	retired := make(chan struct{})
	var retireErr error
	go func() {
		retireErr = m.DeregisterMcpServerContext(ctx, record.Name)
		close(retired)
	}()
	require.Eventually(t, func() bool {
		select {
		case <-retired:
			return true
		default:
		}
		m.sessionManager.mu.RLock()
		defer m.sessionManager.mu.RUnlock()
		return m.sessionManager.closing[record.Name] != nil
	}, 3*time.Second, time.Millisecond)
	request := protocol.CallToolRequest{}
	request.Params.Name = "count"
	_, err = session.client.CallTool(ctx, request)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, calls.Load())
	select {
	case <-retired:
		t.Fatal("retirement returned before stateless cleanup")
	default:
	}
	closeSession()
	select {
	case <-retired:
		require.NoError(t, retireErr)
	case <-ctx.Done():
		t.Fatal("retirement did not complete after stateless cleanup")
	}
}

func TestShutdownReportsGenuineSessionCloseFailure(t *testing.T) {
	sm := NewSessionManager(&SessionManagerConfig{})
	fixture := &registrationFixtureTransport{closeErr: transport.ErrChildShutdownTimeout}
	sm.sessions["failed"] = &ManagedSession{ServerName: "failed", Client: client.NewClient(fixture)}
	m := &MCPService{sessionManager: sm}
	require.ErrorIs(t, m.ShutdownWithError(context.Background()), transport.ErrChildShutdownTimeout)
	require.ErrorIs(t, sm.Shutdown(), transport.ErrChildShutdownTimeout)
	require.Equal(t, 1, fixture.closeCalls)
}

func TestShutdownDrainsSessionsAfterRegistrationCleanupFailure(t *testing.T) {
	sm := NewSessionManager(&SessionManagerConfig{})
	fixture := &registrationFixtureTransport{closeErr: transport.ErrChildShutdownTimeout}
	sm.sessions["cached"] = &ManagedSession{Client: client.NewClient(fixture)}
	coordinator := &registrationCoordinator{
		gate:    make(chan struct{}, 1),
		workers: make(map[string]*registrationWorker),
	}
	coordinator.unlock()
	m := &MCPService{sessionManager: sm, registration: coordinator}
	registrationErr := errors.New("unproved registration cleanup")
	m.retainCleanupFailure("registration", registrationErr)

	err := m.ShutdownWithError(context.Background())
	require.ErrorIs(t, err, registrationErr)
	require.ErrorIs(t, err, fixture.closeErr)
	require.Equal(t, 1, fixture.closeCalls)
}

func TestShutdownSchedulesEveryCloseBeforeWaiting(t *testing.T) {
	sm := NewSessionManager(&SessionManagerConfig{})
	slowClosing, releaseSlow := make(chan struct{}), make(chan struct{})
	fastClosed := make(chan struct{})
	sm.sessions["slow"] = &ManagedSession{Client: client.NewClient(&registrationSessionCleanupTransport{
		afterClose: func() {
			close(slowClosing)
			<-releaseSlow
		},
	})}
	sm.sessions["fast"] = &ManagedSession{Client: client.NewClient(&registrationSessionCleanupTransport{
		afterClose: func() {
			// Require concurrent closure regardless of which map entry is visited first.
			select {
			case <-slowClosing:
			case <-releaseSlow:
			}
			close(fastClosed)
		},
	})}

	guard, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	deadline, cancel := context.WithTimeout(guard, 100*time.Millisecond)
	defer cancel()
	done := make(chan struct{})
	var shutdownErr error
	go func() {
		shutdownErr = sm.shutdown(deadline)
		close(done)
	}()
	defer func() {
		close(releaseSlow)
		<-done
		require.NoError(t, sm.Shutdown())
	}()

	select {
	case <-fastClosed:
	case <-guard.Done():
		t.Fatal("shutdown did not close the second client while the first was blocked")
	}
	select {
	case <-done:
		var cleanupErr *ConnectionCleanupError
		require.ErrorIs(t, shutdownErr, context.DeadlineExceeded)
		require.ErrorAs(t, shutdownErr, &cleanupErr)
	case <-guard.Done():
		t.Fatal("shutdown did not return at its deadline")
	}
}

func TestLegacyDeregisterReportsSessionCloseFailure(t *testing.T) {
	m, db := registrationService(t)
	record, err := model.NewStdioServer("legacy-close", "", "fixture", nil, nil, types.SessionModeStateful)
	require.NoError(t, err)
	require.NoError(t, db.Create(record).Error)
	fixture := &registrationFixtureTransport{closeErr: transport.ErrChildShutdownTimeout}
	m.sessionManager.sessions[record.Name] = &ManagedSession{ServerName: record.Name, Client: client.NewClient(fixture)}
	require.ErrorIs(t, m.DeregisterMcpServer(record.Name), transport.ErrChildShutdownTimeout)
	_, err = m.GetMcpServer(record.Name)
	require.ErrorIs(t, err, apierrors.ErrNotFound)
	require.ErrorIs(t, m.ShutdownWithError(context.Background()), transport.ErrChildShutdownTimeout)
	require.Equal(t, 1, fixture.closeCalls)
}

func TestIdleSweepRespectsActiveLeaseAndRefreshesOnRelease(t *testing.T) {
	sm := NewSessionManager(&SessionManagerConfig{IdleTimeoutSec: 30})
	defer sm.Shutdown()
	require.Nil(t, sm.cleanupDone)
	fixture := &registrationFixtureTransport{}
	sm.createSessionFunc = func(context.Context, *model.McpServer, int) (*client.Client, error) {
		return client.NewClient(fixture), nil
	}
	m := &MCPService{sessionManager: sm}
	record := &model.McpServer{Name: "shared", SessionMode: types.SessionModeStateful}
	session, err := m.getSession(context.Background(), record)
	require.NoError(t, err)
	defer session.closeIfApplicable()
	require.NotNil(t, sm.cleanupDone)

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
	require.NoError(t, sm.Shutdown())
	select {
	case <-sm.cleanupDone:
	default:
		t.Fatal("session sweeper remained active after shutdown")
	}
}
