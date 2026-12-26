package mcp

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"testing"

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
