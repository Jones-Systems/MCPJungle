//go:build linux

package mcp

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/pkg/types"
)

// TestMain-free helper: child behaviour is chosen by A5_CHILD.
func TestA5Child(t *testing.T) {
	mode := os.Getenv("A5_CHILD")
	if mode == "" {
		return
	}
	has := func(s string) bool { return strings.Contains(mode, s) }
	if has("ignoreterm") {
		signal.Ignore(syscall.SIGTERM)
	}
	in := bufio.NewReader(os.Stdin)
	for {
		line, err := in.ReadBytes('\n')
		if err != nil {
			break
		}
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		if json.Unmarshal(line, &req) != nil || len(req.ID) == 0 {
			continue
		}
		if has("noinit") && req.Method == "initialize" {
			continue
		}
		if has("nolist") && req.Method == "tools/list" {
			continue
		}
		var result any = map[string]any{}
		switch req.Method {
		case "initialize":
			result = map[string]any{"protocolVersion": "2025-03-26", "serverInfo": map[string]string{"name": "a5", "version": "1"}, "capabilities": map[string]any{"tools": map[string]any{}}}
		case "tools/list":
			result = map[string]any{"tools": []any{map[string]any{"name": "echo", "inputSchema": map[string]any{"type": "object"}}}}
		case "tools/call":
			if has("diecall") {
				os.Exit(3)
			}
			result = map[string]any{"content": []any{map[string]any{"type": "text", "text": "ok"}}}
		}
		data, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": result})
		fmt.Println(string(data))
	}
	if has("ignoreeof") {
		time.Sleep(time.Hour)
	}
	if has("exit1") {
		os.Exit(1)
	}
	if has("logstderr") {
		fmt.Fprintln(os.Stderr, "shutting down")
	}
	os.Exit(0)
}

func a5Server(t testing.TB, name, mode string, sm types.SessionMode) *model.McpServer {
	t.Helper()
	exe, _ := os.Executable()
	s, err := model.NewStdioServer(name, "", exe, []string{"-test.run=^TestA5Child$"}, map[string]string{"A5_CHILD": mode, "GOMAXPROCS": "1"}, sm)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func a5Shell(t testing.TB, name, script string, sm types.SessionMode) *model.McpServer {
	t.Helper()
	s, err := model.NewStdioServer(name, "", "/bin/sh", []string{"-c", script}, map[string]string{}, sm)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func a5FDs() int { e, _ := os.ReadDir("/proc/self/fd"); return len(e) }

func a5Children() (n int, zombies int) {
	self := os.Getpid()
	ents, _ := os.ReadDir("/proc")
	for _, e := range ents {
		b, err := os.ReadFile("/proc/" + e.Name() + "/stat")
		if err != nil {
			continue
		}
		s := string(b)
		i := strings.LastIndex(s, ")")
		if i < 0 {
			continue
		}
		f := strings.Fields(s[i+1:])
		if len(f) > 1 && f[1] == fmt.Sprint(self) {
			n++
			if f[0] == "Z" {
				zombies++
			}
		}
	}
	return
}

// Race rate: the request context ends while the child is waiting on stdin.
func TestA5CancelRace(t *testing.T) {
	for _, mode := range []string{"noinit", "nolist"} {
		m, _ := registrationService(t)
		bad := 0
		n := 150
		kinds := map[string]int{}
		for i := 0; i < n; i++ {
			s := a5Server(t, fmt.Sprintf("%s-%d", mode, i), mode, types.SessionModeStateless)
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
			err := m.RegisterManagedMcpServer(ctx, registrationInputFor(t, s), s)
			cancel()
			if err == nil {
				t.Fatal("unexpected success")
			}
			var cl *ConnectionCleanupError
			if errors.As(err, &cl) || strings.Contains(err.Error(), "cleanup failed") {
				bad++
				kinds[err.Error()]++
			}
			if w := m.registration.workers[s.Name]; w != nil {
				delete(m.registration.workers, s.Name)
			}
		}
		t.Logf("%s: %d/%d cancelled registrations quarantined; %v", mode, bad, n, kinds)
	}
}

// Deterministic: the launcher already exited 0 when the request ends.
func TestA5CancelAfterLauncherExit(t *testing.T) {
	m, _ := registrationService(t)
	s := a5Shell(t, "launcher", "read line; sleep 3 & exit 0", types.SessionModeStateless)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	in := registrationInputFor(t, s)
	err := m.RegisterManagedMcpServer(ctx, in, s)
	t.Logf("register err: %v", err)
	out, err := m.ResolveRegistration(context.Background(), s.Name, in)
	t.Logf("resolve: %q %v", out, err)
	err = m.DeregisterMcpServerContext(context.Background(), s.Name)
	t.Logf("delete: %v", err)
	delete(m.registration.workers, s.Name)
}

// A stateful backend that exits non-zero.
func TestA5StatefulExitCode(t *testing.T) {
	for _, mode := range []string{"plain", "exit1", "logstderr", "ignoreeof", "diecall"} {
		t.Run(mode, func(t *testing.T) {
			m, _ := registrationService(t)
			s := a5Server(t, "stateful-"+mode, mode, types.SessionModeStateful)
			in := registrationInputFor(t, s)
			if err := m.RegisterManagedMcpServer(context.Background(), in, s); err != nil {
				t.Fatalf("register: %v", err)
			}
			if _, err := m.sessionManager.GetOrCreateSession(context.Background(), s); err != nil {
				t.Fatal(err)
			}
			st := time.Now()
			err := m.DeregisterMcpServerContext(context.Background(), s.Name)
			t.Logf("delete 1 (%v): %v", time.Since(st), err)
			err = m.DeregisterMcpServerContext(context.Background(), s.Name)
			t.Logf("delete 2: %v", err)
			out, err := m.ResolveRegistration(context.Background(), s.Name, in)
			t.Logf("resolve: %q %v", out, err)
			row, _ := m.lifecycle(context.Background(), s.Name)
			t.Logf("row pending=%v state=%s", row.CleanupPending, row.State)
			delete(m.registration.workers, s.Name)
		})
	}
}

func TestA5Leaks(t *testing.T) {
	for _, c := range []struct {
		name   string
		s      *model.McpServer
		cancel time.Duration
		n      int
	}{
		{"ok", a5Server(t, "x", "plain", types.SessionModeStateless), 0, 100},
		{"noinit-cancel", a5Server(t, "x", "noinit", types.SessionModeStateless), 60 * time.Millisecond, 100},
		{"exit-before-init", a5Shell(t, "x", "exit 3", types.SessionModeStateless), 0, 200},
		{"exit0-before-init", a5Shell(t, "x", "exit 0", types.SessionModeStateless), 0, 200},
		{"missing", func() *model.McpServer {
			s, _ := model.NewStdioServer("x", "", "/nonexistent/a5", nil, nil, types.SessionModeStateless)
			return s
		}(), 0, 200},
	} {
		for _, reg := range []bool{false, true} {
			runtime.GC()
			time.Sleep(50 * time.Millisecond)
			g0, f0 := runtime.NumGoroutine(), a5FDs()
			c0, _ := a5Children()
			fails := 0
			cleanup := map[string]int{}
			st := time.Now()
			for i := 0; i < c.n; i++ {
				ctx, cancel := context.WithCancel(context.Background())
				if c.cancel > 0 {
					ctx, cancel = context.WithTimeout(context.Background(), c.cancel)
				}
				cl, err := runStdioServerLifetime(ctx, c.s, 5, reg)
				if err != nil {
					fails++
					var ce *ConnectionCleanupError
					if errors.As(err, &ce) {
						cleanup[ce.Err.Error()]++
					}
				} else {
					cl.Close()
				}
				cancel()
			}
			el := time.Since(st)
			time.Sleep(200 * time.Millisecond)
			g1, f1 := runtime.NumGoroutine(), a5FDs()
			c1, z1 := a5Children()
			t.Logf("%-18s reg=%-5v n=%d fails=%d cleanupErr=%v goroutines %d->%d fds %d->%d children %d->%d (zombies %d) avg %v", c.name, reg, c.n, fails, cleanup, g0, g1, f0, f1, c0, c1, z1, el/time.Duration(c.n))
		}
	}
}
