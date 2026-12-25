//go:build linux || darwin

package mcp

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/mark3labs/mcp-go/client"
	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/pkg/apierrors"
	"github.com/mcpjungle/mcpjungle/pkg/types"
	"gorm.io/gorm"
)

// readyRegistration stores a server as if its managed registration had completed.
func readyRegistration(t *testing.T, db *gorm.DB, s *model.McpServer) *types.RegisterServerInput {
	t.Helper()
	input := registrationInputFor(t, s)
	definition, err := NormalizeRegistration(input)
	if err != nil {
		t.Fatal(err)
	}
	if err = db.Create(s).Error; err != nil {
		t.Fatal(err)
	}
	if err = db.Create(&model.RegistrationLifecycle{Name: s.Name, Definition: definition, ServerID: s.ID, State: "ready"}).Error; err != nil {
		t.Fatal(err)
	}
	return input
}

// blockedSession is a stateful launch that ignores cancellation until released.
type blockedSession struct {
	started, release chan struct{}
	transport        registrationFixtureTransport
}

func blockSessionCreation(m *MCPService) *blockedSession {
	b := &blockedSession{started: make(chan struct{}), release: make(chan struct{})}
	m.sessionManager.createSessionFunc = func(context.Context, *model.McpServer, int) (*client.Client, error) {
		close(b.started)
		<-b.release
		return client.NewClient(&b.transport), nil
	}
	return b
}

func TestHungLaunchDelaysOnlyItsOwnServer(t *testing.T) {
	for _, mode := range []types.SessionMode{types.SessionModeStateless, types.SessionModeStateful} {
		for _, operation := range []string{"resolve", "deregister"} {
			t.Run(string(mode)+"/"+operation, func(t *testing.T) {
				root, commands := transportOwnedRegistrationHarness(t)
				m, db := registrationService(t)
				healthy := transportOwnedRegistrationFixture(t, root, "healthy", nil)
				healthy.SessionMode = mode
				readyRegistration(t, db, healthy)
				hung := transportOwnedRegistrationFixture(t, root, "hung", map[string]string{"MCPJUNGLE_OWNED_NO_INIT": "1"})
				hung.SessionMode = mode
				input := readyRegistration(t, db, hung)
				m.mcpServerInitReqTimeoutSec, m.sessionManager.initReqTimeoutSec = 30, 30

				launched := make(chan error, 1)
				go func() { _, err := m.InvokeTool(context.Background(), "hung__echo", nil); launched <- err }()
				waitRegistrationFile(t, filepath.Join(root, "initializing"))

				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if !m.RegistrationContractAvailable() {
					t.Error("hung launch withdrew the advertised contract")
				}
				if _, err := m.InvokeTool(ctx, "healthy__echo", nil); err != nil {
					t.Errorf("hung launch blocked an unrelated call: %v", err)
				}
				other := &types.RegisterServerInput{Name: "other", Transport: "stdio", Command: "/fixture"}
				if outcome, err := m.ResolveRegistration(ctx, other.Name, other); err != nil || outcome != "absent" {
					t.Errorf("hung launch blocked an unrelated resolve: %q %v", outcome, err)
				}

				if err := registrationSessionCleanupCall(m, ctx, input, operation); err != nil {
					t.Fatalf("hung launch blocked its own %s: %v", operation, err)
				}
				// The hung process is proved gone at the moment the terminal answer is given.
				hungCommand := commands()[0]
				if hungCommand.ProcessState == nil {
					t.Fatal("terminal answer preceded the end of the launch")
				}
				if err := <-launched; !errors.Is(err, context.Canceled) {
					t.Fatalf("hung launch was not cancelled: %v", err)
				}
				count := len(commands())
				if _, err := m.getSession(ctx, hung); !errors.Is(err, apierrors.ErrNotFound) {
					t.Fatalf("fenced name launched again: %v", err)
				}
				if len(commands()) != count || m.sessionManager.HasSession(hung.Name) {
					t.Fatal("fenced name kept or started a session")
				}
			})
		}
	}
}

func TestTerminalAnswerWaitsForLaunchThatIgnoresCancellation(t *testing.T) {
	m, db := registrationService(t)
	s, _ := registrationFixture(t, "stubborn", nil)
	s.SessionMode = types.SessionModeStateful
	input := readyRegistration(t, db, s)
	launch := blockSessionCreation(m)
	launched := make(chan error, 1)
	go func() { _, err := m.getSession(context.Background(), s); launched <- err }()
	<-launch.started

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if outcome, err := m.ResolveRegistration(ctx, s.Name, input); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("terminal answer while a launch was in progress: %q %v", outcome, err)
	}
	close(launch.release)
	if outcome, err := m.ResolveRegistration(context.Background(), s.Name, input); err != nil || outcome != "present" {
		t.Fatalf("resolve after the launch returned: %q %v", outcome, err)
	}
	if launch.transport.closeCalls != 1 || m.sessionManager.HasSession(s.Name) {
		t.Fatal("session from the drained launch outlived the terminal answer")
	}
	<-launched
}

func TestLegacyDeleteAndShutdownDrainLaunches(t *testing.T) {
	for _, operation := range []string{"delete", "shutdown"} {
		t.Run(operation, func(t *testing.T) {
			m, db := registrationService(t)
			s, _ := registrationFixture(t, "legacy", nil)
			s.SessionMode = types.SessionModeStateful
			if err := db.Create(s).Error; err != nil {
				t.Fatal(err)
			}
			launch := blockSessionCreation(m)
			go func() { _, _ = m.getSession(context.Background(), s) }()
			<-launch.started

			finished := make(chan error, 1)
			go func() {
				if operation == "delete" {
					finished <- m.DeregisterMcpServer(s.Name)
					return
				}
				finished <- m.ShutdownRegistrations(context.Background())
			}()
			select {
			case err := <-finished:
				t.Fatalf("%s finished while a launch was in progress: %v", operation, err)
			case <-time.After(50 * time.Millisecond):
			}
			if _, err := m.getSession(context.Background(), s); err == nil {
				t.Fatalf("%s admitted another launch", operation)
			}
			close(launch.release)
			if err := <-finished; err != nil {
				t.Fatal(err)
			}
			if operation == "delete" && (launch.transport.closeCalls != 1 || m.sessionManager.HasSession(s.Name)) {
				t.Fatal("session outlived its deleted server")
			}
		})
	}
}

func TestSessionManagerIsolatesServers(t *testing.T) {
	sm := NewSessionManager(&SessionManagerConfig{InitReqTimeoutSec: 1})
	started, release := make(chan struct{}), make(chan struct{})
	slow := &registrationFixtureTransport{}
	sm.createSessionFunc = func(_ context.Context, s *model.McpServer, _ int) (*client.Client, error) {
		if s.Name != "slow" {
			return client.NewClient(&registrationFixtureTransport{}), nil
		}
		close(started)
		<-release
		return client.NewClient(slow), nil
	}
	go func() { _, _ = sm.GetOrCreateSession(context.Background(), &model.McpServer{Name: "slow"}) }()
	<-started

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	unrelated := make(chan error, 1)
	go func() { _, err := sm.GetOrCreateSession(ctx, &model.McpServer{Name: "fast"}); unrelated <- err }()
	select {
	case err := <-unrelated:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("slow session creation blocked another server")
	}
	waiting, stop := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer stop()
	if _, err := sm.GetOrCreateSession(waiting, &model.McpServer{Name: "slow"}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiting caller ignored its deadline: %v", err)
	}

	time.AfterFunc(20*time.Millisecond, func() { close(release) })
	sm.CloseAllSessions()
	if slow.closeCalls != 1 || sm.SessionCount() != 0 {
		t.Fatal("a session being created survived CloseAllSessions")
	}
}

func TestLateFailureKeepsReplacementSession(t *testing.T) {
	m, db := registrationService(t)
	s, _ := registrationFixture(t, "shared", nil)
	s.SessionMode = types.SessionModeStateful
	if err := db.Create(s).Error; err != nil {
		t.Fatal(err)
	}
	var transports []*registrationFixtureTransport
	m.sessionManager.createSessionFunc = func(context.Context, *model.McpServer, int) (*client.Client, error) {
		transports = append(transports, &registrationFixtureTransport{})
		return client.NewClient(transports[len(transports)-1]), nil
	}
	get := func() *sessionResult {
		t.Helper()
		session, err := m.getSession(context.Background(), s)
		if err != nil {
			t.Fatal(err)
		}
		return session
	}
	first, second := get(), get()
	lost := errors.New("transport closed")
	first.invalidateOnError(lost)
	replacement := get()
	second.invalidateOnError(lost) // shared the lost connection, but reports it after the replacement exists
	if transports[0].closeCalls != 1 || transports[1].closeCalls != 0 || get().client != replacement.client {
		t.Fatal("a late failure of the old session closed its replacement")
	}
}
