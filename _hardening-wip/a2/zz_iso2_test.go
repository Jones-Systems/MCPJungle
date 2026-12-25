package mcp

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mark3labs/mcp-go/server"
	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/pkg/types"

	protocol "github.com/mark3labs/mcp-go/mcp"
)

func TestProbeSlowClose(t *testing.T) {
	m, d := probeService(t)
	probeStdioServer(t, d, "slow", map[string]string{"PROBE_IGNORE_EOF": "1"}, types.SessionModeStateful)
	fast := probeHTTPBackend(t, 0, 0)
	probeHTTPServer(t, d, "b1", fast, types.SessionModeStateless)
	probeHTTPServer(t, d, "bs", fast, types.SessionModeStateful)
	if _, err := m.InvokeTool(context.Background(), "slow__echo", nil); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		timed("delete of a stateful server that exits 2s late", 20*time.Second, func(ctx context.Context) error { return m.DeregisterMcpServer("slow") })
	}()
	time.Sleep(200 * time.Millisecond)
	timed("  meanwhile: unrelated stateless call", 20*time.Second, func(ctx context.Context) error { _, err := m.InvokeTool(ctx, "b1__echo", nil); return err })
	wg.Wait()
	// Invalidation after a failed call.
	probeStdioServer(t, d, "slow2", map[string]string{"PROBE_IGNORE_EOF": "1", "PROBE_CALL_MS": "300"}, types.SessionModeStateful)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	wg.Add(1)
	go func() {
		defer wg.Done()
		timed("call that times out on a stateful server", 20*time.Second, func(context.Context) error { _, err := m.InvokeTool(ctx, "slow2__echo", nil); return err })
	}()
	time.Sleep(300 * time.Millisecond)
	timed("  meanwhile: unrelated stateful call", 20*time.Second, func(ctx context.Context) error { _, err := m.InvokeTool(ctx, "bs__echo", nil); return err })
	timed("  meanwhile: unrelated stateless call", 20*time.Second, func(ctx context.Context) error { _, err := m.InvokeTool(ctx, "b1__echo", nil); return err })
	wg.Wait()
}

// One caller gives up; what happens to other callers of the same healthy stateful server?
func TestProbeCancelKillsShared(t *testing.T) {
	m, d := probeService(t)
	probeStdioServer(t, d, "shared", map[string]string{"PROBE_CALL_MS": "500"}, types.SessionModeStateful)
	if _, err := m.InvokeTool(context.Background(), "shared__echo", nil); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var failed atomic.Int32
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := m.InvokeTool(context.Background(), "shared__echo", nil); err != nil {
				failed.Add(1)
				if failed.Load() == 1 {
					fmt.Println("CANCEL innocent caller error:", err)
				}
			}
		}()
	}
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(100*time.Millisecond, cancel)
	_, err := m.InvokeTool(ctx, "shared__echo", nil)
	wg.Wait()
	fmt.Printf("CANCEL cancelled caller: %v; innocent failures %d of 4\n", err, failed.Load())
}

// Backend process dies under load; new calls keep arriving. Count calls that fail after the first new session exists.
func TestProbeInvalidateStorm(t *testing.T) {
	m, d := probeService(t)
	var creates atomic.Int32
	inner := m.sessionManager.createSessionFunc
	m.sessionManager.createSessionFunc = wrapCreate(inner, &creates)
	srv := probeStdioServer(t, d, "st", map[string]string{"PROBE_CALL_MS": "200", "PROBE_INIT_MS": "100"}, types.SessionModeStateful)
	_ = srv
	if _, err := m.InvokeTool(context.Background(), "st__echo", nil); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var ok, bad atomic.Int32
	stop := make(chan struct{})
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if _, err := m.InvokeTool(context.Background(), "st__echo", nil); err != nil {
					bad.Add(1)
				} else {
					ok.Add(1)
				}
			}
		}()
	}
	time.Sleep(300 * time.Millisecond)
	m.sessionManager.mu.RLock()
	c := m.sessionManager.sessions["st"].Client
	m.sessionManager.mu.RUnlock()
	_ = c.Close() // the single failure
	time.Sleep(4 * time.Second)
	close(stop)
	wg.Wait()
	fmt.Printf("STORM one backend loss, 8 callers, 4s: ok=%d failed=%d sessions created=%d (ideal: failed<=8, created=2)\n", ok.Load(), bad.Load(), creates.Load())
}

func TestProbeStatefulSSE(t *testing.T) {
	s := server.NewMCPServer("b", "1", server.WithToolCapabilities(true))
	s.AddTool(protocol.NewTool("echo"), func(ctx context.Context, r protocol.CallToolRequest) (*protocol.CallToolResult, error) {
		return protocol.NewToolResultText("ok"), nil
	})
	ts := server.NewTestServer(s)
	defer ts.Close()
	m, d := probeService(t)
	srv, err := model.NewSSEServer("sse", "", ts.URL+"/sse", "", types.SessionModeStateful)
	if err != nil {
		t.Fatal(err)
	}
	if err = d.Create(srv).Error; err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 3; i++ {
		ctx, cancel := context.WithCancel(context.Background()) // like an HTTP request context
		tctx, tcancel := context.WithTimeout(ctx, 5*time.Second)
		b := time.Now()
		_, err := m.InvokeTool(tctx, "sse__echo", nil)
		fmt.Printf("SSE   stateful call %d in its own request: %v %v\n", i, time.Since(b).Round(time.Millisecond), err)
		tcancel()
		cancel()
		time.Sleep(50 * time.Millisecond)
	}
}
