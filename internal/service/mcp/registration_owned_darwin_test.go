//go:build darwin

package mcp

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/pkg/types"
)

func TestDarwinOwnedRegistrationStdioFixture(t *testing.T) {
	if os.Getenv("MCPJUNGLE_DARWIN_FIXTURE") != "1" {
		return
	}
	root := os.Getenv("MCPJUNGLE_DARWIN_ROOT")
	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		var request struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		if json.Unmarshal(scanner.Bytes(), &request) != nil || len(request.ID) == 0 {
			continue
		}
		var result any
		switch request.Method {
		case "initialize":
			if os.Getenv("MCPJUNGLE_DARWIN_NO_INIT") == "1" {
				_ = os.WriteFile(filepath.Join(root, "initializing"), nil, 0600)
				continue
			}
			result = map[string]any{"protocolVersion": "2025-03-26", "serverInfo": map[string]string{"name": "darwin-fixture", "version": "1"}, "capabilities": map[string]any{"tools": map[string]any{}}}
		case "tools/list":
			_ = os.WriteFile(filepath.Join(root, "listing"), nil, 0600)
			if os.Getenv("MCPJUNGLE_DARWIN_BLOCK_LIST") == "1" {
				for {
					if _, err := os.Stat(filepath.Join(root, "release")); err == nil {
						break
					}
					time.Sleep(5 * time.Millisecond)
				}
			}
			result = map[string]any{"tools": []any{map[string]any{"name": "echo", "inputSchema": map[string]any{"type": "object"}}}}
		default:
			result = map[string]any{}
		}
		data, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": request.ID, "result": result})
		fmt.Println(string(data))
	}
	os.Exit(0)
}

// Serial top-level tests restore this factory before Go releases parallel tests.
// Service cleanup is registered later and runs before this harness checks Wait and removes its root.
func darwinOwnedRegistrationHarness(t *testing.T) (string, func() []*exec.Cmd) {
	t.Helper()
	root, err := os.MkdirTemp("", "mcpjungle-darwin-owned-")
	if err != nil {
		t.Fatal(err)
	}
	original := registrationCommandContext
	var mu sync.Mutex
	var commands []*exec.Cmd
	registrationCommandContext = func(ctx context.Context, command string, args ...string) *exec.Cmd {
		cmd := original(ctx, command, args...)
		cmd.Dir = root
		mu.Lock()
		commands = append(commands, cmd)
		mu.Unlock()
		return cmd
	}
	snapshot := func() []*exec.Cmd {
		mu.Lock()
		defer mu.Unlock()
		return append([]*exec.Cmd(nil), commands...)
	}
	t.Cleanup(func() {
		defer func() { registrationCommandContext = original }()
		for _, cmd := range snapshot() {
			if cmd.Process != nil && cmd.ProcessState == nil {
				t.Errorf("transport Wait not proved; fixture root retained: %s", root)
				return
			}
		}
		if err := os.RemoveAll(root); err != nil {
			t.Errorf("fixture cleanup: %v", err)
		}
	})
	return root, snapshot
}

func darwinOwnedRegistrationFixture(t *testing.T, root, name string, extra map[string]string) *model.McpServer {
	t.Helper()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	env := map[string]string{"HOME": root, "TMPDIR": root, "OTEL_ENABLED": "false", "MCPJUNGLE_DARWIN_FIXTURE": "1", "MCPJUNGLE_DARWIN_ROOT": root}
	for key, value := range extra {
		env[key] = value
	}
	s, err := model.NewStdioServer(name, "", executable, []string{"-test.run=^TestDarwinOwnedRegistrationStdioFixture$"}, env, types.SessionModeStateless)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func assertDarwinTransportWait(t *testing.T, commands []*exec.Cmd) {
	t.Helper()
	if len(commands) == 0 {
		t.Fatal("fixture did not construct an owned command")
	}
	for _, cmd := range commands {
		if cmd.Process == nil || cmd.ProcessState == nil {
			t.Fatal("transport-owned Wait did not produce ProcessState")
		}
		status, ok := cmd.ProcessState.Sys().(syscall.WaitStatus)
		if !ok || (!status.Exited() && !status.Signaled()) {
			t.Fatalf("unclassified Wait result: %v", cmd.ProcessState)
		}
		t.Logf("owned transport Wait: exited=%v signaled=%v code=%d", status.Exited(), status.Signaled(), cmd.ProcessState.ExitCode())
	}
}

func TestDarwinOwnedRegistrationInitializeCancellationReaps(t *testing.T) {
	root, commands := darwinOwnedRegistrationHarness(t)
	m, _ := registrationService(t)
	s := darwinOwnedRegistrationFixture(t, root, "native-no-init", map[string]string{"MCPJUNGLE_DARWIN_NO_INIT": "1"})
	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	if err := m.RegisterManagedMcpServer(ctx, registrationInputFor(t, s), s); err == nil {
		t.Fatal("initialization cancellation acknowledged success")
	}
	assertDarwinTransportWait(t, commands())
}

func TestDarwinOwnedRegistrationDiscoveryCancellationReapsAndFences(t *testing.T) {
	root, commands := darwinOwnedRegistrationHarness(t)
	m, _ := registrationService(t)
	s := darwinOwnedRegistrationFixture(t, root, "native-discovery", map[string]string{"MCPJUNGLE_DARWIN_BLOCK_LIST": "1"})
	input := registrationInputFor(t, s)
	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	if err := m.RegisterManagedMcpServer(ctx, input, s); err == nil {
		t.Fatal("discovery cancellation acknowledged success")
	}
	if _, err := os.Stat(filepath.Join(root, "listing")); err != nil {
		t.Fatal("fixture never reached discovery")
	}
	assertDarwinTransportWait(t, commands())
	if tools, err := m.ListTools(); err != nil || len(tools) != 0 {
		t.Fatal("cancelled discovery published tools")
	}
	outcome, err := m.ResolveRegistration(context.Background(), s.Name, input)
	if err != nil || outcome != "absent" {
		t.Fatalf("resolve=%s err=%v", outcome, err)
	}
	assertRegistrationConflict(t, m.RegisterManagedMcpServer(context.Background(), input, s), "name_fenced")
	if len(commands()) != 1 {
		t.Fatal("fenced retry launched another child")
	}
}

func TestDarwinOwnedRegistrationRestartPreservesCatalogAndReaping(t *testing.T) {
	root, commands := darwinOwnedRegistrationHarness(t)
	m, db := registrationService(t)
	s := darwinOwnedRegistrationFixture(t, root, "native-restart", nil)
	input := registrationInputFor(t, s)
	if err := m.RegisterManagedMcpServer(context.Background(), input, s); err != nil {
		t.Fatal(err)
	}
	assertDarwinTransportWait(t, commands())
	restarted := registrationServiceForDB(t, db)
	defer restarted.sessionManager.Shutdown()
	if restarted.mcpProxyServer.GetTool(s.Name+"__echo") == nil {
		t.Fatal("restart lost catalog")
	}
	outcome, err := restarted.ResolveRegistration(context.Background(), s.Name, input)
	if err != nil || outcome != "present" {
		t.Fatalf("resolve=%s err=%v", outcome, err)
	}
	if err := restarted.DeregisterMcpServerContext(context.Background(), s.Name); err != nil {
		t.Fatal(err)
	}
	if len(commands()) != 1 {
		t.Fatal("restart or terminal cleanup started another child")
	}
	assertDarwinTransportWait(t, commands())
}

func TestDarwinOwnedRegistrationFailedDrainDeclinesCapability(t *testing.T) {
	_, commands := darwinOwnedRegistrationHarness(t)
	m, _ := registrationService(t)
	ctx := context.Background()
	_, cancel := context.WithCancel(context.Background())
	defer cancel()
	worker := &registrationWorker{cancel: cancel, done: make(chan struct{}), cleanupErr: errors.New("fixture failed drain")}
	close(worker.done)
	m.registration.workers["fixture"] = worker
	if err := m.ShutdownRegistrations(ctx); !errors.Is(err, worker.cleanupErr) {
		t.Fatalf("failed drain=%v", err)
	}
	if m.RegistrationContractAvailable() {
		t.Fatal("failed drain advertised capability")
	}
	// The synthetic worker has no process; remove it after asserting its retained failure.
	delete(m.registration.workers, "fixture")
	if len(commands()) != 0 {
		t.Fatal("failed-drain fixture unexpectedly launched a child")
	}
}
