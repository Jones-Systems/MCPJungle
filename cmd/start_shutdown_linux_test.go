package cmd

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/mcpjungle/mcpjungle/internal/db"
)

// TestStartShutdownGatewayFixture is the gateway process of the shutdown tests.
func TestStartShutdownGatewayFixture(t *testing.T) {
	if os.Getenv("MCPJUNGLE_SHUTDOWN_FIXTURE") != "gateway" {
		return
	}
	startServerCmd.SetContext(context.Background())
	if err := runStartServer(startServerCmd, nil); err != nil {
		t.Fatal(err)
	}
}

// TestStartShutdownBackendFixture is a stdio MCP server. In "hang" mode it never answers tools/list; in
// "ignore-eof" mode it keeps running after its input closes, once a tool has been called.
func TestStartShutdownBackendFixture(t *testing.T) {
	mode := os.Getenv("MCPJUNGLE_SHUTDOWN_FIXTURE")
	if mode != "hang" && mode != "ignore-eof" {
		return
	}
	if path := os.Getenv("MCPJUNGLE_SHUTDOWN_PID"); path != "" {
		if err := os.WriteFile(path, []byte(strconv.Itoa(os.Getpid())), 0600); err != nil {
			t.Fatal(err)
		}
	}
	results := map[string]string{
		"initialize": `{"protocolVersion":"2025-03-26","capabilities":{"tools":{}},"serverInfo":{"name":"fixture","version":"1"}}`,
		"tools/call": `{"content":[]}`,
	}
	if mode != "hang" {
		results["tools/list"] = `{"tools":[{"name":"noop","inputSchema":{"type":"object"}}]}`
	}
	called := false
	input := bufio.NewScanner(os.Stdin)
	for input.Scan() {
		var request struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		if json.Unmarshal(input.Bytes(), &request) == nil && results[request.Method] != "" {
			called = called || request.Method == "tools/call"
			fmt.Printf(`{"jsonrpc":"2.0","id":%s,"result":%s}`+"\n", request.ID, results[request.Method])
		}
	}
	if mode == "ignore-eof" && called {
		time.Sleep(time.Minute)
	}
}

type shutdownGateway struct {
	t       *testing.T
	command *exec.Cmd
	output  bytes.Buffer
	url     string
	dbPath  string
}

func startShutdownGateway(t *testing.T) *shutdownGateway {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	_ = listener.Close()
	_, port, _ := net.SplitHostPort(address)
	root := t.TempDir()
	g := &shutdownGateway{t: t, url: "http://" + address, dbPath: filepath.Join(root, "gateway.db")}
	g.command = exec.Command(os.Args[0], "-test.run=^TestStartShutdownGatewayFixture$")
	g.command.Dir = root
	g.command.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + root, "TMPDIR=" + root, "MCPJUNGLE_SHUTDOWN_FIXTURE=gateway", BindPortEnvVar + "=" + port, SQLiteDBPathEnvVar + "=" + g.dbPath}
	g.command.Stdout, g.command.Stderr = &g.output, &g.output
	if err = g.command.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if g.command.ProcessState == nil {
			_ = g.command.Process.Kill()
			_ = g.command.Wait()
		}
	})
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if response, err := http.Get(g.url + "/health"); err == nil {
			_ = response.Body.Close()
			return g
		}
		if time.Now().After(deadline) {
			_ = g.command.Process.Kill()
			_ = g.command.Wait()
			t.Fatalf("gateway did not start: %s", g.output.String())
		}
	}
}

func (g *shutdownGateway) post(ctx context.Context, path string, body any) (int, string, error) {
	g.t.Helper()
	data, err := json.Marshal(body)
	if err != nil {
		g.t.Fatal(err)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, g.url+path, bytes.NewReader(data))
	if err != nil {
		g.t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return 0, "", err
	}
	defer response.Body.Close()
	data, err = io.ReadAll(response.Body)
	return response.StatusCode, string(data), err
}

func (g *shutdownGateway) stop() error {
	if err := g.command.Process.Signal(syscall.SIGTERM); err != nil {
		g.t.Fatal(err)
	}
	return g.command.Wait()
}

func TestStartShutdownLeavesCompleteDatabaseFile(t *testing.T) {
	g := startShutdownGateway(t)
	if err := g.stop(); err != nil {
		t.Fatalf("clean stop: %v\n%s", err, g.output.String())
	}
	// Owners copy, move and rename the documented file on its own.
	moved := filepath.Join(t.TempDir(), "moved.db")
	if err := os.Rename(g.dbPath, moved); err != nil {
		t.Fatal(err)
	}
	conn, err := db.NewDBConnection("", moved)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(conn)
	// The first start of a development gateway stores its configuration.
	var configs int
	if err = conn.Raw("SELECT COUNT(*) FROM server_configs").Scan(&configs).Error; err != nil || configs != 1 {
		t.Fatalf("stopped gateway's database file is incomplete: configs=%d err=%v", configs, err)
	}
}

func TestStartShutdownFailedDrainClosesOtherSessions(t *testing.T) {
	g := startShutdownGateway(t)
	pidPath := filepath.Join(t.TempDir(), "pid")
	args := []string{"-test.run=^TestStartShutdownBackendFixture$"}
	healthy := map[string]any{"name": "healthy", "transport": "stdio", "command": os.Args[0], "args": args, "session_mode": "stateful",
		"env": map[string]string{"MCPJUNGLE_SHUTDOWN_FIXTURE": "ignore-eof", "MCPJUNGLE_SHUTDOWN_PID": pidPath}}
	if status, body, err := g.post(context.Background(), "/api/v0/servers", healthy); err != nil || status != http.StatusCreated {
		t.Fatalf("register: status=%d body=%s err=%v", status, body, err)
	}
	if status, body, err := g.post(context.Background(), "/api/v0/tools/invoke", map[string]any{"name": "healthy__noop"}); err != nil || status != http.StatusOK {
		t.Fatalf("invoke: status=%d body=%s err=%v", status, body, err)
	}
	data, err := os.ReadFile(pidPath)
	if err != nil {
		t.Fatal(err)
	}
	pid, err := strconv.Atoi(string(data))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGKILL) })

	// The launcher exits while its server keeps the pipes, so canceling this request leaves unproved cleanup.
	startedPath := filepath.Join(t.TempDir(), "started")
	launcher := map[string]any{"name": "unproved", "transport": "stdio", "command": "/bin/sh",
		"args": append([]string{"-c", `exec 3<&0; "$0" "$@" <&3 & exit 0`, os.Args[0]}, args...), "env": map[string]string{"MCPJUNGLE_SHUTDOWN_FIXTURE": "hang", "MCPJUNGLE_SHUTDOWN_PID": startedPath}}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	go func() {
		for ctx.Err() == nil {
			if _, err := os.Stat(startedPath); err == nil {
				time.Sleep(100 * time.Millisecond)
				cancel()
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()
	if _, _, err = g.post(ctx, "/api/v0/servers?registration_contract=1", launcher); err == nil {
		t.Fatal("hanging registration completed")
	}
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		response, err := http.Get(g.url + "/api/v0/registration-status")
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(response.Body)
		_ = response.Body.Close()
		if strings.Contains(string(body), "unproved") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("fixture left no cleanup failure: %s", body)
		}
	}
	if err = g.stop(); err == nil || !strings.Contains(g.output.String(), "registration drain failed") {
		t.Fatalf("failed drain was not reported: err=%v\n%s", err, g.output.String())
	}
	if err = syscall.Kill(pid, 0); err != syscall.ESRCH {
		t.Fatalf("unrelated stateful server %d outlived the gateway: %v", pid, err)
	}
}
