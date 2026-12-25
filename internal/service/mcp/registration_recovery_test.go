//go:build linux || darwin

package mcp

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/mark3labs/mcp-go/server"
	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/internal/telemetry"
	"github.com/mcpjungle/mcpjungle/pkg/types"
	"gorm.io/gorm"
)

func restartRegistrationService(t *testing.T, db *gorm.DB) (*MCPService, error) {
	t.Helper()
	sessions := NewSessionManager(&SessionManagerConfig{DB: db, InitReqTimeoutSec: 2})
	t.Cleanup(sessions.Shutdown)
	return NewMCPService(&ServiceConfig{DB: db, RegistrationSingleWriter: true, McpProxyServer: server.NewMCPServer("fixture", "1", server.WithToolCapabilities(false), server.WithToolFilter(ProxyToolFilter)), SseMcpProxyServer: server.NewMCPServer("sse", "1"), Metrics: telemetry.NewNoopCustomMetrics(), McpServerInitReqTimeout: 2, SessionManager: sessions})
}

func TestManagedRetirementAcceptsReapedNonzeroSessionExit(t *testing.T) {
	for _, operation := range []string{"resolve", "deregister"} {
		t.Run(operation, func(t *testing.T) {
			m, db := registrationService(t)
			fixture, _ := registrationFixture(t, "nonzero-exit", nil)
			conf, err := fixture.GetStdioConfig()
			if err != nil {
				t.Fatal(err)
			}
			// The server ends with status 3 once its stdin closes, as many real servers do.
			args := append([]string{"-c", `"$0" "$@"; exit 3`, conf.Command}, conf.Args...)
			s, err := model.NewStdioServer(fixture.Name, "", "/bin/sh", args, conf.Env, types.SessionModeStateful)
			if err != nil {
				t.Fatal(err)
			}
			input := registrationInputFor(t, s)
			if err = m.RegisterManagedMcpServer(context.Background(), input, s); err != nil {
				t.Fatal(err)
			}
			if _, err = m.getSession(context.Background(), s); err != nil {
				t.Fatal(err)
			}
			if err = registrationSessionCleanupCall(m, context.Background(), input, operation); err != nil {
				t.Fatalf("reaped session process reported as unfinished cleanup: %v", err)
			}
			if err = m.DeregisterMcpServerContext(context.Background(), s.Name); err != nil {
				t.Fatal(err)
			}
			var row model.RegistrationLifecycle
			if err = db.First(&row, "name = ?", s.Name).Error; err != nil || row.State != "retired" || row.CleanupPending {
				t.Fatalf("name was not retired: %+v, err=%v", row, err)
			}
		})
	}
}

func TestManagedDeleteCanceledBeforeCommitStaysRetryable(t *testing.T) {
	m, db := registrationService(t)
	s, _ := registrationFixture(t, "canceled-commit", nil)
	if err := m.RegisterManagedMcpServer(context.Background(), registrationInputFor(t, s), s); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	const callback = "fixture:cancel_before_commit"
	if err := db.Callback().Update().After("gorm:update").Register(callback, func(tx *gorm.DB) {
		if values, ok := tx.Statement.Dest.(map[string]any); ok && values["state"] == "retired" {
			cancel()
			// Let database/sql roll back first, so that Commit reports ErrTxDone.
			time.Sleep(20 * time.Millisecond)
		}
	}); err != nil {
		t.Fatal(err)
	}
	err := m.DeregisterMcpServerContext(ctx, s.Name)
	_ = db.Callback().Update().Remove(callback)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled delete error = %v", err)
	}
	row, err := m.lifecycle(context.Background(), s.Name)
	if err != nil || row == nil || !row.Fenced || row.CleanupPending {
		t.Fatalf("rolled-back delete lost its retryable fence: %+v, err=%v", row, err)
	}
	if err = m.DeregisterMcpServerContext(context.Background(), s.Name); err != nil {
		t.Fatalf("delete retry failed: %v", err)
	}
}

func TestRestartIsolatesRowsWithoutTheirServer(t *testing.T) {
	for _, test := range []struct {
		name          string
		state         string
		boundServerID uint
		nameInUse     bool
		wantState     string
	}{
		{name: "server deleted", state: "ready", boundServerID: 99, wantState: "retired"},
		{name: "server replaced", state: "ready", boundServerID: 99, nameInUse: true, wantState: "ready"},
		{name: "reserved name in use", state: "reserved", nameInUse: true, wantState: "reserved"},
		{name: "retired name in use", state: "retired", nameInUse: true, wantState: "retired"},
	} {
		t.Run(test.name, func(t *testing.T) {
			m, db := registrationService(t)
			healthy, _ := registrationFixture(t, "healthy", nil)
			if err := m.RegisterManagedMcpServer(context.Background(), registrationInputFor(t, healthy), healthy); err != nil {
				t.Fatal(err)
			}
			// A gateway without lifecycle support can delete or reuse the name while the row remains.
			other, _ := registrationFixture(t, "changed-elsewhere", nil)
			input := registrationInputFor(t, other)
			definition, err := NormalizeRegistration(input)
			if err != nil {
				t.Fatal(err)
			}
			if test.nameInUse {
				if err = db.Create(other).Error; err != nil {
					t.Fatal(err)
				}
			}
			if err = db.Create(&model.RegistrationLifecycle{Name: other.Name, Definition: definition, ServerID: test.boundServerID, State: test.state, Fenced: test.state == "retired"}).Error; err != nil {
				t.Fatal(err)
			}
			restarted, err := restartRegistrationService(t, db)
			if err != nil {
				t.Fatalf("one lifecycle row stopped the gateway: %v", err)
			}
			if restarted.mcpProxyServer.GetTool("healthy__echo") == nil {
				t.Fatal("unrelated registration lost its tools")
			}
			row, err := restarted.lifecycle(context.Background(), other.Name)
			if err != nil || row == nil || row.State != test.wantState || !row.Fenced || row.CleanupPending {
				t.Fatalf("name was not isolated: %+v, err=%v", row, err)
			}
			if err = restarted.registrationReady(context.Background(), other.Name); err == nil {
				t.Fatal("isolated name is usable")
			}
			_, err = restarted.GetMcpServer(other.Name)
			if test.nameInUse != (err == nil) {
				t.Fatalf("startup changed the unbound server: %v", err)
			}
			outcome, err := restarted.ResolveRegistration(context.Background(), other.Name, input)
			if test.nameInUse {
				assertRegistrationConflict(t, err, "definition_mismatch")
			} else if err != nil || outcome != "absent" {
				t.Fatalf("resolve=%q err=%v", outcome, err)
			}
		})
	}
}

func TestRestartRefusesChangedReadyDefinition(t *testing.T) {
	m, db := registrationService(t)
	s, _ := registrationFixture(t, "changed-definition", nil)
	if err := m.RegisterManagedMcpServer(context.Background(), registrationInputFor(t, s), s); err != nil {
		t.Fatal(err)
	}
	if err := db.Model(s).Update("description", "changed outside lifecycle").Error; err != nil {
		t.Fatal(err)
	}
	_, err := restartRegistrationService(t, db)
	assertRegistrationConflict(t, err, "definition_mismatch")
	if !strings.Contains(err.Error(), s.Name) {
		t.Fatalf("startup error does not name the registration: %v", err)
	}
}

func TestShutdownDrainsEveryWorkerBeforeReportingRetainedFailure(t *testing.T) {
	m, _ := registrationService(t)
	retained := errors.New("fixture retained cleanup failure")
	m.registration.workers["failed"] = &registrationWorker{cancel: func() {}, done: make(chan struct{}), cleanupErr: retained}
	close(m.registration.workers["failed"].done)
	stopping := make(chan struct{})
	live := &registrationWorker{cancel: func() { close(stopping) }, done: make(chan struct{})}
	m.registration.workers["live"] = live
	result := make(chan error, 1)
	go func() { result <- m.ShutdownRegistrations(context.Background()) }()
	<-stopping
	select {
	case err := <-result:
		t.Errorf("shutdown returned while a worker was running: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(live.done)
	if !t.Failed() {
		if err := <-result; !errors.Is(err, retained) {
			t.Errorf("shutdown lost the retained failure: %v", err)
		}
	}
	// The synthetic workers own nothing; remove them before the service teardown drains again.
	delete(m.registration.workers, "failed")
	delete(m.registration.workers, "live")
}
