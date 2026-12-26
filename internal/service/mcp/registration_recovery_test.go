package mcp

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/mark3labs/mcp-go/client"
	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func TestRegistrationWritesRequireWriter(t *testing.T) {
	_, db := registrationService(t)
	ctx := context.Background()
	s, _ := registrationFixture(t, "unguarded", nil)
	definition, err := NormalizeRegistration(registrationInputFor(t, s))
	require.NoError(t, err)
	require.NoError(t, db.Create(s).Error)
	row := model.RegistrationLifecycle{Name: s.Name, Definition: definition, State: "committed", ServerID: s.ID}
	require.NoError(t, db.Create(&row).Error)
	unguarded := newTestLifecycleService(t, db)
	require.False(t, unguarded.RegistrationContractAvailable())
	require.Error(t, unguarded.DeregisterMcpServerContext(ctx, s.Name))
	var persisted model.RegistrationLifecycle
	require.NoError(t, db.First(&persisted, "name = ?", s.Name).Error)
	require.Equal(t, row, persisted)
	require.NoError(t, db.First(&model.McpServer{}, s.ID).Error)

	const legacyName = "unguarded-legacy"
	_, worker, err := unguarded.beginRegistration(ctx, legacyName, "", false)
	require.NoError(t, err)
	worker.cleanupErr = errors.New("fixture close failure")
	unguarded.finishRegistration(legacyName, worker, false, worker.cleanupErr)
	t.Cleanup(func() {
		<-unguarded.registration.gate
		delete(unguarded.registration.workers, legacyName)
		unguarded.registration.unlock()
	})
	pending, err := unguarded.lifecycle(ctx, legacyName)
	require.NoError(t, err)
	require.Nil(t, pending)
}

type registrationPostgresFixtureDialect struct{ gorm.Dialector }

func (registrationPostgresFixtureDialect) Name() string { return "postgres" }

func TestLegacyPostgresCleanupFailurePersistsAcrossRestart(t *testing.T) {
	_, conn := registrationService(t)
	// Exercise the PostgreSQL lifecycle policy with isolated disk storage and no shared test server.
	db := conn.Session(&gorm.Session{NewDB: true})
	db.Dialector = registrationPostgresFixtureDialect{db.Dialector}
	config := &ServiceConfig{DB: db}
	m := &MCPService{db: db, registration: newRegistrationCoordinator(config)}
	require.False(t, m.RegistrationContractAvailable())
	ctx := context.Background()
	const name = "legacy-postgres-cleanup"
	_, worker, err := m.beginRegistration(ctx, name, "fixture", false)
	require.NoError(t, err)
	worker.cleanupErr = errors.New("fixture close failure")
	m.finishRegistration(name, worker, false, worker.cleanupErr)

	restarted := &MCPService{db: db, registration: newRegistrationCoordinator(config)}
	row, err := restarted.lifecycle(ctx, name)
	require.NoError(t, err)
	require.NotNil(t, row)
	require.True(t, row.Fenced && row.CleanupPending)
	_, _, err = restarted.beginRegistration(ctx, name, "fixture", false)
	assertRegistrationConflict(t, err, "name_fenced")
}

func TestLegacyCleanupFailurePersistsOnUnsupportedPlatform(t *testing.T) {
	_, conn := registrationService(t)
	start := func() *MCPService {
		r := newRegistrationCoordinator(&ServiceConfig{DB: conn})
		r.platform = "windows"
		return &MCPService{db: conn, registration: r}
	}
	m := start()
	require.False(t, m.RegistrationContractAvailable())
	ctx := context.Background()
	const name = "legacy-windows-cleanup"
	_, worker, err := m.beginRegistration(ctx, name, "fixture", false)
	require.NoError(t, err)
	worker.cleanupErr = errors.New("fixture close failure")
	m.finishRegistration(name, worker, false, worker.cleanupErr)

	restarted := start()
	row, err := restarted.lifecycle(ctx, name)
	require.NoError(t, err)
	require.NotNil(t, row)
	require.True(t, row.Fenced)
	require.True(t, row.CleanupPending)
	require.Zero(t, row.ServerID, "discovery failed before publication")
	_, _, err = restarted.beginRegistration(ctx, name, "fixture", false)
	assertRegistrationConflict(t, err, "name_fenced")
}

func TestRegistrationDBCleanupRetriesAfterRestart(t *testing.T) {
	for _, rejectFailureRecord := range []bool{false, true} {
		t.Run(fmt.Sprintf("reject_failure_record_%t", rejectFailureRecord), func(t *testing.T) {
			m, db := registrationService(t)
			ctx := context.Background()
			s, _ := registrationFixture(t, "retry-database-cleanup", nil)
			input := registrationInputFor(t, s)
			require.NoError(t, m.RegisterManagedMcpServer(ctx, input, s))
			fixture := &registrationFixtureTransport{}
			m.sessionManager.sessions[s.Name] = &ManagedSession{ServerName: s.Name, Client: client.NewClient(fixture)}
			require.NoError(t, db.Exec("CREATE TRIGGER reject_tool_delete BEFORE DELETE ON tools BEGIN SELECT RAISE(ABORT, 'fixture delete failed'); END").Error)
			if rejectFailureRecord {
				require.NoError(t, db.Exec("CREATE TRIGGER reject_failure_record BEFORE UPDATE OF state ON registration_lifecycles WHEN NEW.state = 'cleanup_failed' BEGIN SELECT RAISE(ABORT, 'fixture failure record rejected'); END").Error)
			}

			require.ErrorContains(t, m.DeregisterMcpServerContext(ctx, s.Name), "fixture delete failed")
			require.Equal(t, 1, fixture.closeCalls)
			restarted := registrationServiceForDB(t, db)
			t.Cleanup(restarted.Shutdown)
			status, err := restarted.RegistrationCleanupStatus(ctx)
			require.NoError(t, err)
			require.Equal(t, []string{s.Name}, status.CleanupPendingNames)
			_, err = restarted.ResolveRegistration(ctx, s.Name, input)
			require.Error(t, err)
			require.ErrorContains(t, restarted.DeregisterMcpServerContext(ctx, s.Name), "fixture delete failed")
			require.NoError(t, db.Exec("DROP TRIGGER reject_tool_delete").Error)
			require.NoError(t, restarted.DeregisterMcpServerContext(ctx, s.Name))
			outcome, err := restarted.ResolveRegistration(ctx, s.Name, input)
			require.NoError(t, err)
			require.Equal(t, "absent", outcome)
		})
	}
}

func TestRegistrationUnprovedCloseRemainsFencedAfterRestart(t *testing.T) {
	m, input, fixture := registrationSessionCleanupFixture(t)
	ctx := context.Background()
	fixture.closeErr = context.Canceled
	fixture.afterClose = func() {
		row, err := m.lifecycle(ctx, input.Name)
		require.NoError(t, err)
		require.True(t, row.CleanupPending, "the close began before the durable cleanup fence was recorded")
	}
	require.ErrorIs(t, m.DeregisterMcpServerContext(ctx, input.Name), context.Canceled)
	require.Equal(t, 1, fixture.closeCalls)
	before, err := m.lifecycle(ctx, input.Name)
	require.NoError(t, err)
	require.True(t, before.Fenced && before.CleanupPending)

	restarted := registrationServiceForDB(t, m.db)
	t.Cleanup(restarted.Shutdown)
	assertRegistrationConflict(t, restarted.DeregisterMcpServerContext(ctx, input.Name), "cleanup_pending")
	_, err = restarted.ResolveRegistration(ctx, input.Name, input)
	assertRegistrationConflict(t, err, "cleanup_pending")
	after, err := restarted.lifecycle(ctx, input.Name)
	require.NoError(t, err)
	require.Equal(t, before, after)
}

func TestRegistrationClosureProofWriteFailure(t *testing.T) {
	m, input, fixture := registrationSessionCleanupFixture(t)
	ctx := context.Background()
	require.NoError(t, m.db.Exec(`CREATE TRIGGER reject_close_proof BEFORE UPDATE OF state ON registration_lifecycles
		WHEN NEW.state = 'session_closed' BEGIN SELECT RAISE(ABORT, 'fixture close proof write failed'); END`).Error)
	require.ErrorContains(t, m.DeregisterMcpServerContext(ctx, input.Name), "fixture close proof write failed")
	require.Equal(t, 1, fixture.closeCalls)

	restarted := registrationServiceForDB(t, m.db)
	t.Cleanup(restarted.Shutdown)
	assertRegistrationConflict(t, restarted.DeregisterMcpServerContext(ctx, input.Name), "cleanup_pending")

	require.NoError(t, m.db.Exec("DROP TRIGGER reject_close_proof").Error)
	require.NoError(t, m.DeregisterMcpServerContext(ctx, input.Name))
	require.Equal(t, 1, fixture.closeCalls)
	outcome, err := m.ResolveRegistration(ctx, input.Name, input)
	require.NoError(t, err)
	require.Equal(t, "absent", outcome)
}

func TestRegistrationRetriesPreCloseCancellationAfterMarkerRollbackFails(t *testing.T) {
	for _, operation := range []string{"resolve", "deregister"} {
		t.Run(operation, func(t *testing.T) {
			m, input, fixture := registrationSessionCleanupFixture(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			require.NoError(t, m.db.Exec(`CREATE TRIGGER reject_marker_rollback BEFORE UPDATE OF cleanup_pending ON registration_lifecycles
				WHEN OLD.cleanup_pending AND NOT NEW.cleanup_pending BEGIN SELECT RAISE(ABORT, 'fixture marker rollback failed'); END`).Error)
			const callback = "fixture:cancel_after_pending_marker"
			markedPending := false
			require.NoError(t, m.db.Callback().Update().After("gorm:commit_or_rollback_transaction").Register(callback, func(tx *gorm.DB) {
				updates, _ := tx.Statement.Dest.(map[string]any)
				if tx.Error == nil && updates["cleanup_pending"] == true && !markedPending {
					markedPending = true
					cancel()
				}
			}))
			t.Cleanup(func() { _ = m.db.Callback().Update().Remove(callback) })

			err := registrationSessionCleanupCall(m, ctx, input, operation)
			require.ErrorIs(t, err, context.Canceled)
			require.ErrorContains(t, err, "fixture marker rollback failed")
			require.Zero(t, fixture.closeCalls)
			require.True(t, m.sessionManager.HasSession(input.Name))
			row, err := m.lifecycle(context.Background(), input.Name)
			require.NoError(t, err)
			require.NotNil(t, row)
			require.True(t, row.Fenced && row.CleanupPending)
			require.NoError(t, m.db.Exec("DROP TRIGGER reject_marker_rollback").Error)

			restarted := registrationServiceForDB(t, m.db)
			t.Cleanup(restarted.Shutdown)
			assertRegistrationConflict(t, registrationSessionCleanupCall(restarted, context.Background(), input, operation), "cleanup_pending")

			require.NoError(t, registrationSessionCleanupCall(m, context.Background(), input, operation))
			require.Equal(t, 1, fixture.closeCalls)
			row, err = m.lifecycle(context.Background(), input.Name)
			require.NoError(t, err)
			require.NotNil(t, row)
			require.True(t, row.Fenced)
			require.False(t, row.CleanupPending)
			require.NoError(t, m.DeregisterMcpServerContext(context.Background(), input.Name))
			require.Equal(t, 1, fixture.closeCalls)
		})
	}
}

func TestRegistrationDeleteFencesManagedRowCommittedAfterLookup(t *testing.T) {
	m, db := registrationService(t)
	s, _ := registrationFixture(t, "commit-during-delete", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	lookupDone, resume := make(chan struct{}), make(chan struct{})
	resumeDelete := sync.OnceFunc(func() { close(resume) })
	const callback = "fixture:pause_after_missing_lifecycle_lookup"
	require.NoError(t, db.Callback().Query().After("gorm:query").Register(callback, func(tx *gorm.DB) {
		if tx.Statement.Context == ctx && tx.Statement.Schema != nil && tx.Statement.Schema.Name == "RegistrationLifecycle" && errors.Is(tx.Error, gorm.ErrRecordNotFound) {
			close(lookupDone)
			<-resume
		}
	}))
	t.Cleanup(func() { _ = db.Callback().Query().Remove(callback) })
	result, done := make(chan error, 1), make(chan struct{})
	go func() {
		defer close(done)
		result <- m.DeregisterMcpServerContext(ctx, s.Name)
	}()
	defer func() { resumeDelete(); <-done }()
	select {
	case <-lookupDone:
	case err := <-result:
		t.Fatalf("DELETE did not pause after the missing row: %v", err)
	case <-ctx.Done():
		t.Fatal("DELETE never reached the lookup")
	}

	require.NoError(t, m.RegisterManagedMcpServer(ctx, registrationInputFor(t, s), s))
	toolName := mergeServerToolNames(s.Name, "echo")
	require.NotNil(t, m.mcpProxyServer.GetTool(toolName))
	fixture := &registrationFixtureTransport{}
	m.sessionManager.mu.Lock()
	m.sessionManager.sessions[s.Name] = &ManagedSession{ServerName: s.Name, Client: client.NewClient(fixture)}
	m.sessionManager.mu.Unlock()
	removedBeforeClose := false
	m.toolDeletionCallback = func(names ...string) {
		for _, name := range names {
			if name == toolName && fixture.closeCalls == 0 {
				removedBeforeClose = true
			}
		}
	}
	resumeDelete()
	require.NoError(t, <-result)
	require.Equal(t, 1, fixture.closeCalls)
	require.True(t, removedBeforeClose)
	require.Nil(t, m.mcpProxyServer.GetTool(toolName))
	row, err := m.lifecycle(ctx, s.Name)
	require.NoError(t, err)
	require.NotNil(t, row)
	require.True(t, registrationRetired(row))
}

func TestRegistrationDeleteUnpublishesRowFencedAfterLookup(t *testing.T) {
	m, db := registrationService(t)
	s, _ := registrationFixture(t, "fenced-during-delete", nil)
	input := registrationInputFor(t, s)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	registrationCtx, cancelRegistration := context.WithCancel(ctx)
	defer cancelRegistration()
	toolName := mergeServerToolNames(s.Name, "echo")
	groupTools := map[string]bool{}
	m.SetToolAdditionCallback(func(name string) error {
		groupTools[name] = true
		cancelRegistration()
		return nil
	})
	m.SetToolDeletionCallback(func(names ...string) {
		for _, name := range names {
			delete(groupTools, name)
		}
	})
	require.NoError(t, db.Exec("CREATE TRIGGER reject_tool_delete BEFORE DELETE ON tools BEGIN SELECT RAISE(ABORT, 'fixture delete failed'); END").Error)
	const callback = "fixture:publish_and_fence_after_missing_lifecycle_lookup"
	require.NoError(t, db.Callback().Query().After("gorm:query").Register(callback, func(tx *gorm.DB) {
		if tx.Statement.Context != ctx || tx.Statement.Schema == nil || tx.Statement.Schema.Name != "RegistrationLifecycle" || !errors.Is(tx.Error, gorm.ErrRecordNotFound) {
			return
		}
		// Complete the canceled registration between DELETE's first and second lookups.
		require.ErrorIs(t, m.RegisterManagedMcpServer(registrationCtx, input, s), context.Canceled)
		row, err := m.lifecycle(ctx, s.Name)
		require.NoError(t, err)
		require.NotNil(t, row)
		require.True(t, row.Fenced)
		require.False(t, row.CleanupPending)
		require.Equal(t, s.ID, row.ServerID)
		require.True(t, groupTools[toolName])
	}))
	t.Cleanup(func() { _ = db.Callback().Query().Remove(callback) })

	require.ErrorContains(t, m.DeregisterMcpServerContext(ctx, s.Name), "fixture delete failed")
	require.NotContains(t, groupTools, toolName)
	require.Nil(t, m.mcpProxyServer.GetTool(toolName))
}

func TestRegistrationRetirementReplacesDefinition(t *testing.T) {
	m, db := registrationService(t)
	ctx := context.Background()
	s, _ := registrationFixture(t, "retirement-fingerprint", map[string]string{"FIXTURE_TOKEN": "secret-fixture-value"})
	input := registrationInputFor(t, s)
	require.NoError(t, m.RegisterManagedMcpServer(ctx, input, s))
	require.NoError(t, m.DeregisterMcpServerContext(ctx, s.Name))
	row, err := m.lifecycle(ctx, s.Name)
	require.NoError(t, err)
	require.NotNil(t, row)
	require.Equal(t, "retired", row.State)
	normalized, err := NormalizeRegistration(input)
	require.NoError(t, err)
	require.True(t, row.Definition == fmt.Sprintf("sha256:v1:%x", sha256.Sum256([]byte(normalized))), "retirement retained the raw registration definition")
	var count int64
	require.NoError(t, db.Unscoped().Model(&model.McpServer{}).Where("name = ?", s.Name).Count(&count).Error)
	require.Zero(t, count)

	restarted := registrationServiceForDB(t, db)
	t.Cleanup(restarted.Shutdown)
	outcome, err := restarted.ResolveRegistration(ctx, s.Name, input)
	require.NoError(t, err)
	require.Equal(t, "absent", outcome)
	assertRegistrationConflict(t, restarted.RegisterManagedMcpServer(ctx, input, s), "name_fenced")
	input.Env["FIXTURE_TOKEN"] = "different-fixture-value"
	_, err = restarted.ResolveRegistration(ctx, s.Name, input)
	assertRegistrationConflict(t, err, "definition_mismatch")
}

func TestRegistrationStartupSkipsRetiredCleanup(t *testing.T) {
	_, db := registrationService(t)
	s, _ := registrationFixture(t, "old-retired", nil)
	input := registrationInputFor(t, s)
	definition, err := NormalizeRegistration(input)
	require.NoError(t, err)
	legacy := model.RegistrationLifecycle{Name: s.Name, Definition: definition, Fenced: true, State: "retired"}
	require.NoError(t, db.Create(&legacy).Error)
	fingerprint := fmt.Sprintf("sha256:v1:%x", sha256.Sum256([]byte(definition)))
	alreadyScrubbed := model.RegistrationLifecycle{Name: "already-scrubbed", Definition: fingerprint, Fenced: true, State: "retired"}
	require.NoError(t, db.Create(&alreadyScrubbed).Error)
	require.NoError(t, db.Callback().Delete().Before("gorm:delete").Register("reject_retired_cleanup", func(tx *gorm.DB) {
		_ = tx.AddError(errors.New("startup attempted to delete from a retired registration"))
	}))
	require.NoError(t, db.Exec(`CREATE TRIGGER reject_unchanged_tombstone BEFORE UPDATE ON registration_lifecycles
		WHEN OLD.name = 'already-scrubbed' BEGIN SELECT RAISE(ABORT, 'startup rewrote an unchanged tombstone'); END`).Error)

	restarted := registrationServiceForDB(t, db)
	t.Cleanup(restarted.Shutdown)
	current, err := restarted.lifecycle(context.Background(), legacy.Name)
	require.NoError(t, err)
	require.NotNil(t, current)
	legacy.Definition = fingerprint
	require.Equal(t, legacy, *current)
}

func TestRegistrationStartupLeavesFencedPendingLegacyDefinitionUntouched(t *testing.T) {
	_, db := registrationService(t)
	ctx := context.Background()
	s, _ := registrationFixture(t, "legacy-pending", nil)
	input := registrationInputFor(t, s)
	definition, err := NormalizeRegistration(input)
	require.NoError(t, err)
	legacy := model.RegistrationLifecycle{Name: s.Name, Definition: definition, Fenced: true, State: "reserved", CleanupPending: true}
	require.NoError(t, db.Create(&legacy).Error)
	require.NoError(t, db.Exec(`CREATE TRIGGER reject_pending_backfill BEFORE UPDATE ON registration_lifecycles
		WHEN OLD.name = 'legacy-pending' BEGIN SELECT RAISE(ABORT, 'startup rewrote a pending registration'); END`).Error)

	restarted := registrationServiceForDB(t, db)
	t.Cleanup(restarted.Shutdown)
	current, err := restarted.lifecycle(ctx, legacy.Name)
	require.NoError(t, err)
	require.Equal(t, &legacy, current)
	require.True(t, restarted.RegistrationContractAvailable())
	_, err = restarted.ResolveRegistration(ctx, legacy.Name, input)
	assertRegistrationConflict(t, err, "cleanup_pending")
}
