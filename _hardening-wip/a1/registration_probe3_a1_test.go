//go:build linux || darwin

package mcp

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mcpjungle/mcpjungle/internal/db"
	"github.com/mcpjungle/mcpjungle/internal/migrations"
	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/pkg/types"
	"gorm.io/gorm"
)

func probeProdDB(t *testing.T) *gorm.DB {
	t.Helper()
	d, err := db.NewDBConnection("", filepath.Join(t.TempDir(), "gateway.db"))
	if err != nil {
		t.Fatal(err)
	}
	if err = migrations.Migrate(d); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s, _ := d.DB(); _ = s.Close() })
	return d
}

func TestStressDeleteCancel(t *testing.T) {
	d := probeProdDB(t)
	m := registrationServiceForDB(t, d)
	const n = 4000
	var maxD time.Duration
	errs := map[string]int{}
	pending := 0
	for i := 0; i < n; i++ {
		s, _ := model.NewStdioServer(fmt.Sprintf("s-%d", i), "", "/fixture", nil, nil, types.SessionModeStateless)
		def, _ := NormalizeRegistration(registrationInputFor(t, s))
		_ = d.Create(s)
		_ = d.Create(&model.RegistrationLifecycle{Name: s.Name, Definition: def, ServerID: s.ID, State: "ready"})
		ctx, cancel := context.WithCancel(context.Background())
		if i > 20 {
			delay := time.Duration(rand.Int63n(int64(maxD)))
			time.AfterFunc(delay, cancel)
		}
		st := time.Now()
		err := m.DeregisterMcpServerContext(ctx, s.Name)
		if i > 5 && i <= 20 && time.Since(st) > maxD {
			maxD = time.Since(st)
		}
		cancel()
		if err != nil {
			errs[err.Error()]++
		}
		var row model.RegistrationLifecycle
		_ = d.First(&row, "name = ?", s.Name)
		if row.CleanupPending {
			pending++
		}
	}
	t.Logf("max uncancelled delete %v; %d deletes; errors=%v; rows left cleanup_pending=%d", maxD, n, errs, pending)
}

func TestStressBusyCancel(t *testing.T) {
	d := probeProdDB(t)
	m := registrationServiceForDB(t, d)
	s, _ := model.NewStdioServer("busy", "", "/fixture", nil, nil, types.SessionModeStateless)
	def, _ := NormalizeRegistration(registrationInputFor(t, s))
	_ = d.Create(s)
	_ = d.Create(&model.RegistrationLifecycle{Name: s.Name, Definition: def, ServerID: s.ID, State: "ready", Fenced: true})
	row, _ := m.lifecycle(context.Background(), s.Name)
	sqlDB, _ := d.DB()
	conn, _ := sqlDB.Conn(context.Background())
	if _, err := conn.ExecContext(context.Background(), "BEGIN IMMEDIATE"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	st := time.Now()
	err := m.removeManagedRows(ctx, row)
	t.Logf("busy+cancel err=%v (%T) after %v", err, err, time.Since(st))
	_, _ = conn.ExecContext(context.Background(), "ROLLBACK")
	_ = conn.Close()
}

const probePy = `
import sys,json
blob=bytearray(MEM*1024*1024)
for i in range(0,len(blob),4096): blob[i]=1
for line in sys.stdin:
    r=json.loads(line)
    if 'id' not in r: continue
    m=r['method']
    if m=='initialize': res={"protocolVersion":"2025-03-26","serverInfo":{"name":"f","version":"1"},"capabilities":{"tools":{}}}
    elif m=='tools/list': res={"tools":[{"name":"echo","inputSchema":{"type":"object"}}]}
    else: res={}
    print(json.dumps({"jsonrpc":"2.0","id":r['id'],"result":res}),flush=True)
`

func TestStressRegisterCancel(t *testing.T) {
	d := probeProdDB(t)
	m := registrationServiceForDB(t, d)
	root := t.TempDir()
	script := filepath.Join(root, "s.py")
	mem := os.Getenv("PROBE_MEM")
	if mem == "" {
		mem = "64"
	}
	src := ""
	for i := 0; i < len(probePy); i++ {
		src += string(probePy[i])
	}
	src = replaceAll(src, "MEM", mem)
	if err := os.WriteFile(script, []byte(src), 0600); err != nil {
		t.Fatal(err)
	}
	var total time.Duration
	pending, cancelled, ok := 0, 0, 0
	errs := map[string]int{}
	const n = 220
	for i := 0; i < n; i++ {
		s, _ := model.NewStdioServer(fmt.Sprintf("r-%d", i), "", "/usr/bin/python3", []string{"-I", script}, nil, types.SessionModeStateless)
		ctx, cancel := context.WithCancel(context.Background())
		if i >= 10 {
			avg := total / 10
			// anywhere in the life of the attempt
			time.AfterFunc(time.Duration(rand.Int63n(int64(avg))), cancel)
		}
		st := time.Now()
		err := m.RegisterManagedMcpServer(ctx, registrationInputFor(t, s), s)
		if i < 10 {
			if err != nil {
				t.Fatal(err)
			}
			total += time.Since(st)
		}
		if err != nil {
			cancelled++
			errs[err.Error()]++
		} else {
			ok++
		}
		cancel()
		var row model.RegistrationLifecycle
		_ = d.First(&row, "name = ?", s.Name)
		if row.CleanupPending {
			pending++
		}
	}
	t.Logf("mem=%sMB avg register %v; ok=%d cancelled=%d quarantined=%d errs=%v", mem, total/10, ok, cancelled, pending, errs)
}

func replaceAll(s, a, b string) string {
	for {
		i := -1
		for j := 0; j+len(a) <= len(s); j++ {
			if s[j:j+len(a)] == a {
				i = j
				break
			}
		}
		if i < 0 {
			return s
		}
		s = s[:i] + b + s[i+len(a):]
	}
}
