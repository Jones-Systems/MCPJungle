//go:build linux || darwin

package mcp

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/mark3labs/mcp-go/server"
	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/internal/telemetry"
	"github.com/mcpjungle/mcpjungle/pkg/types"
	"gorm.io/gorm"
)

func probeRestart(db *gorm.DB) (*MCPService, error) {
	return NewMCPService(&ServiceConfig{DB: db, RegistrationSingleWriter: true, McpProxyServer: server.NewMCPServer("fixture", "1", server.WithToolCapabilities(false), server.WithToolFilter(ProxyToolFilter)), SseMcpProxyServer: server.NewMCPServer("sse", "1"), Metrics: telemetry.NewNoopCustomMetrics(), McpServerInitReqTimeout: 2, SessionManager: NewSessionManager(&SessionManagerConfig{DB: db, IdleTimeoutSec: 0, InitReqTimeoutSec: 2})})
}

func TestProbeDeleteCancelBeforeCommit(t *testing.T) {
	m, db := registrationService(t)
	s, _ := registrationFixture(t, "pre-commit", nil)
	input := registrationInputFor(t, s)
	if err := m.RegisterManagedMcpServer(context.Background(), input, s); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	const callback = "probe:cancel"
	n := 0
	if err := db.Callback().Update().After("gorm:update").Register(callback, func(tx *gorm.DB) {
		n++
		if n == 2 {
			cancel()
			time.Sleep(20 * time.Millisecond)
		}
	}); err != nil {
		t.Fatal(err)
	}
	err := m.DeregisterMcpServerContext(ctx, s.Name)
	_ = db.Callback().Update().Remove(callback)
	var row model.RegistrationLifecycle
	_ = db.First(&row, "name = ?", s.Name)
	t.Logf("updates=%d err=%v (%T) is ctx=%v row state=%s pending=%v fenced=%v", n, err, err, errors.Is(err, context.Canceled), row.State, row.CleanupPending, row.Fenced)
	if row.CleanupPending {
		t.Errorf("cancelled transaction marked cleanup pending")
	}
}

func TestProbeStartupBadRows(t *testing.T) {
	cases := map[string]func(db *gorm.DB, s *model.McpServer, def string) error{
		"ready-missing-server": func(db *gorm.DB, s *model.McpServer, def string) error {
			return db.Create(&model.RegistrationLifecycle{Name: s.Name, Definition: def, ServerID: 77, State: "ready"}).Error
		},
		"ready-mismatch": func(db *gorm.DB, s *model.McpServer, def string) error {
			s.Description = "changed"
			if err := db.Create(s).Error; err != nil {
				return err
			}
			return db.Create(&model.RegistrationLifecycle{Name: s.Name, Definition: def, ServerID: s.ID, State: "ready"}).Error
		},
		"retired-name-in-use": func(db *gorm.DB, s *model.McpServer, def string) error {
			if err := db.Create(s).Error; err != nil {
				return err
			}
			return db.Create(&model.RegistrationLifecycle{Name: s.Name, Definition: def, State: "retired", Fenced: true}).Error
		},
	}
	for name, setup := range cases {
		t.Run(name, func(t *testing.T) {
			m, db := registrationService(t)
			healthy, _ := registrationFixture(t, "healthy", nil)
			if err := m.RegisterManagedMcpServer(context.Background(), registrationInputFor(t, healthy), healthy); err != nil {
				t.Fatal(err)
			}
			bad, _ := registrationFixture(t, "bad", nil)
			def, _ := NormalizeRegistration(registrationInputFor(t, bad))
			if err := setup(db, bad, def); err != nil {
				t.Fatal(err)
			}
			r, err := probeRestart(db)
			t.Logf("startup err=%v", err)
			if err != nil {
				t.Error("one bad row stopped every server")
				return
			}
			if r.mcpProxyServer.GetTool("healthy__echo") == nil {
				t.Error("healthy lost")
			}
		})
	}
}

func TestProbeShutdownDrain(t *testing.T) {
	fails := 0
	for i := 0; i < 20; i++ {
		m, _ := registrationService(t)
		failed := &registrationWorker{cancel: func() {}, done: make(chan struct{}), cleanupErr: errors.New("retained")}
		close(failed.done)
		live := &registrationWorker{cancel: func() {}, done: make(chan struct{})}
		m.registration.workers["failed"] = failed
		m.registration.workers["live"] = live
		drained := make(chan struct{})
		go func() { time.Sleep(20 * time.Millisecond); close(drained); close(live.done) }()
		err := m.ShutdownRegistrations(context.Background())
		select {
		case <-drained:
		default:
			fails++
		}
		if err == nil {
			t.Fatal("no error")
		}
		<-live.done
		delete(m.registration.workers, "failed")
		delete(m.registration.workers, "live")
	}
	t.Logf("returned while a worker was live: %d/20", fails)
	if fails > 0 {
		t.Error("shutdown returned with a live worker")
	}
}

func TestProbeCatalogAfterFenceAndRestart(t *testing.T) {
	m, db := registrationService(t)
	s := legacyCatalogRows(t, db)
	if _, err := m.EnablePrompts(s.Name); err != nil {
		t.Fatal(err)
	}
	if _, err := m.EnableResources(s.Name); err != nil {
		t.Fatal(err)
	}
	t.Logf("before: prompts=%d resources=%d", legacyCatalogProxyCount(t, m, true), legacyCatalogProxyCount(t, m, false))
	outcome, err := m.ResolveRegistration(context.Background(), s.Name, registrationInputFor(t, s))
	t.Logf("resolve %s %v; prompts=%d resources=%d", outcome, err, legacyCatalogProxyCount(t, m, true), legacyCatalogProxyCount(t, m, false))
	r, err := probeRestart(db)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("fenced restart; prompts=%d resources=%d", legacyCatalogProxyCount(t, r, true), legacyCatalogProxyCount(t, r, false))
	db.Model(&model.RegistrationLifecycle{}).Where("name = ?", s.Name).Update("cleanup_pending", true)
	r, err = probeRestart(db)
	if err != nil {
		t.Fatal(err)
	}
	ps, _ := r.ListPrompts()
	rs, _ := r.ListResources()
	t.Logf("quarantined restart; proxy prompts=%d resources=%d; listed prompts=%d resources=%d", legacyCatalogProxyCount(t, r, true), legacyCatalogProxyCount(t, r, false), len(ps), len(rs))
	_ = types.TransportSSE
}
