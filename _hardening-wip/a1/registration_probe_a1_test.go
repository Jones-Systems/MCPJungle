//go:build linux || darwin

package mcp

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/pkg/types"
	"gorm.io/gorm"
)

func probeShellServer(t *testing.T, name, tail string, mode types.SessionMode) *model.McpServer {
	t.Helper()
	base, _ := registrationFixture(t, name, nil)
	conf, err := base.GetStdioConfig()
	if err != nil {
		t.Fatal(err)
	}
	s, err := model.NewStdioServer(name, "", "/bin/sh", append([]string{"-c", `"$0" "$@"; ` + tail, conf.Command}, conf.Args...), conf.Env, mode)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestProbeStatefulNonzeroExit(t *testing.T) {
	for _, tail := range []string{"exit 3", "exec sleep 60"} {
		for _, op := range []string{"resolve", "delete"} {
			t.Run(tail+"/"+op, func(t *testing.T) {
				m, db := registrationService(t)
				s := probeShellServer(t, "stateful-exit", tail, types.SessionModeStateful)
				input := registrationInputFor(t, s)
				if err := m.RegisterManagedMcpServer(context.Background(), input, s); err != nil {
					t.Fatal(err)
				}
				if _, err := m.getSession(context.Background(), s); err != nil {
					t.Fatal(err)
				}
				started := time.Now()
				var err error
				if op == "resolve" {
					_, err = m.ResolveRegistration(context.Background(), s.Name, input)
				} else {
					err = m.DeregisterMcpServerContext(context.Background(), s.Name)
				}
				t.Logf("%s err=%v after %v", op, err, time.Since(started))
				err2 := m.DeregisterMcpServerContext(context.Background(), s.Name)
				t.Logf("retry delete err=%v", err2)
				var row model.RegistrationLifecycle
				_ = db.First(&row, "name = ?", s.Name)
				t.Logf("row=%+v", row)
				if err != nil {
					t.Errorf("exited process reported as pending cleanup: %v", err)
				}
			})
		}
	}
}

func TestProbeDeleteCancelMidTransaction(t *testing.T) {
	for _, table := range []string{"tools", "prompts", "resources", "mcp_servers", "upstream_oauth_tokens"} {
		t.Run(table, func(t *testing.T) {
			m, db := registrationService(t)
			s, _ := registrationFixture(t, "mid-tx", nil)
			input := registrationInputFor(t, s)
			if err := m.RegisterManagedMcpServer(context.Background(), input, s); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			const callback = "probe:cancel"
			if err := db.Callback().Delete().After("gorm:delete").Register(callback, func(tx *gorm.DB) {
				if tx.Statement.Table == table {
					cancel()
					time.Sleep(20 * time.Millisecond)
				}
			}); err != nil {
				t.Fatal(err)
			}
			err := m.DeregisterMcpServerContext(ctx, s.Name)
			_ = db.Callback().Delete().Remove(callback)
			var row model.RegistrationLifecycle
			_ = db.First(&row, "name = ?", s.Name)
			t.Logf("err=%v (%T) is ctx=%v row state=%s pending=%v fenced=%v", err, err, errors.Is(err, context.Canceled), row.State, row.CleanupPending, row.Fenced)
			if row.CleanupPending {
				t.Errorf("cancelled transaction marked cleanup pending")
			}
		})
	}
}
