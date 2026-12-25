package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	protocol "github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
	"github.com/mcpjungle/mcpjungle/internal/db"
	"github.com/mcpjungle/mcpjungle/internal/migrations"
	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/pkg/types"
	"gorm.io/gorm"
)

func TestMain(m *testing.M) {
	if os.Getenv("PROBE_STDIO") == "1" {
		probeStdio()
		return
	}
	os.Exit(m.Run())
}

func probeStdio() {
	delay, _ := strconv.Atoi(os.Getenv("PROBE_INIT_MS"))
	call, _ := strconv.Atoi(os.Getenv("PROBE_CALL_MS"))
	sc := bufio.NewScanner(os.Stdin)
	var mu sync.Mutex
	for sc.Scan() {
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		if json.Unmarshal(sc.Bytes(), &req) != nil || len(req.ID) == 0 {
			continue
		}
		go func() {
			var result any = map[string]any{}
			switch req.Method {
			case "initialize":
				time.Sleep(time.Duration(delay) * time.Millisecond)
				result = map[string]any{"protocolVersion": "2025-03-26", "serverInfo": map[string]string{"name": "p", "version": "1"}, "capabilities": map[string]any{"tools": map[string]any{}}}
			case "tools/list":
				result = map[string]any{"tools": []any{map[string]any{"name": "echo", "inputSchema": map[string]any{"type": "object"}}}}
			case "tools/call":
				time.Sleep(time.Duration(call) * time.Millisecond)
				result = map[string]any{"content": []any{map[string]any{"type": "text", "text": "ok"}}}
			}
			data, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": result})
			mu.Lock()
			fmt.Println(string(data))
			mu.Unlock()
		}()
	}
	if os.Getenv("PROBE_IGNORE_EOF") == "1" {
		time.Sleep(time.Hour)
	}
	os.Exit(0)
}

func probeService(t *testing.T) (*MCPService, *gorm.DB) {
	t.Helper()
	log.SetOutput(io.Discard)
	d, err := db.NewDBConnection("", filepath.Join(t.TempDir(), "gateway.db"))
	if err != nil {
		t.Fatal(err)
	}
	if err = migrations.Migrate(d); err != nil {
		t.Fatal(err)
	}
	m := probeNewService(t, d)
	t.Cleanup(func() {
		m.sessionManager.Shutdown()
		s, _ := d.DB()
		s.Close()
	})
	return m, d
}

func probeHTTPBackend(t *testing.T, initDelay, callDelay time.Duration) string {
	s := server.NewMCPServer("b", "1", server.WithToolCapabilities(true))
	s.AddTool(protocol.NewTool("echo"), func(ctx context.Context, r protocol.CallToolRequest) (*protocol.CallToolResult, error) {
		select {
		case <-time.After(callDelay):
		case <-ctx.Done():
		}
		return protocol.NewToolResultText("ok"), nil
	})
	h := server.NewStreamableHTTPServer(s)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && initDelay > 0 {
			b, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(b))
			if bytes.Contains(b, []byte(`"initialize"`)) {
				select {
				case <-time.After(initDelay):
				case <-r.Context().Done():
					return
				}
			}
		}
		h.ServeHTTP(w, r)
	}))
	t.Cleanup(func() { ts.CloseClientConnections(); ts.Close() })
	return ts.URL + "/mcp"
}

func probeHTTPServer(t *testing.T, d *gorm.DB, name, url string, mode types.SessionMode) *model.McpServer {
	s, err := model.NewStreamableHTTPServer(name, "", url, "", nil, mode)
	if err != nil {
		t.Fatal(err)
	}
	s.Enabled = true
	if err = d.Create(s).Error; err != nil {
		t.Fatal(err)
	}
	return s
}

func probeStdioServer(t *testing.T, d *gorm.DB, name string, env map[string]string, mode types.SessionMode) *model.McpServer {
	exe, _ := os.Executable()
	e := map[string]string{"PROBE_STDIO": "1"}
	for k, v := range env {
		e[k] = v
	}
	s, err := model.NewStdioServer(name, "", exe, nil, e, mode)
	if err != nil {
		t.Fatal(err)
	}
	s.Enabled = true
	if err = d.Create(s).Error; err != nil {
		t.Fatal(err)
	}
	return s
}

func probeLoad(t *testing.T, m *MCPService, label string, names []string, workers, per int) {
	var mu sync.Mutex
	var lat []time.Duration
	var wg sync.WaitGroup
	start := time.Now()
	errs := 0
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < per; i++ {
				b := time.Now()
				_, err := m.InvokeTool(context.Background(), names[w%len(names)]+"__echo", nil)
				e := time.Since(b)
				mu.Lock()
				lat = append(lat, e)
				if err != nil {
					errs++
					if errs == 1 {
						t.Logf("first error: %v", err)
					}
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	total := time.Since(start)
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	fmt.Printf("PROBE %-44s workers=%-3d calls=%-4d thr=%8.1f/s p50=%-10v p99=%-10v max=%-10v errs=%d\n", label, workers, len(lat), float64(len(lat))/total.Seconds(), lat[len(lat)/2].Round(100*time.Microsecond), lat[len(lat)*99/100].Round(100*time.Microsecond), lat[len(lat)-1].Round(100*time.Microsecond), errs)
}

func TestProbeThroughput(t *testing.T) {
	for _, tc := range []struct {
		name       string
		init, call time.Duration
		per        int
	}{{"http init=0 call=0", 0, 0, 20}, {"http init=20ms call=0", 20 * time.Millisecond, 0, 10}, {"http init=0 call=50ms", 0, 50 * time.Millisecond, 10}} {
		for _, mode := range []types.SessionMode{types.SessionModeStateless, types.SessionModeStateful} {
			m, d := probeService(t)
			var names []string
			for i := 0; i < 16; i++ {
				n := fmt.Sprintf("s%d", i)
				probeHTTPServer(t, d, n, probeHTTPBackend(t, tc.init, tc.call), mode)
				names = append(names, n)
			}
			for _, w := range []int{1, 16} {
				probeLoad(t, m, fmt.Sprintf("%s %s one", tc.name, mode), names[:1], w, tc.per)
			}
			probeLoad(t, m, fmt.Sprintf("%s %s 16 servers", tc.name, mode), names, 16, tc.per)
		}
	}
	m, d := probeService(t)
	var names []string
	for i := 0; i < 8; i++ {
		n := fmt.Sprintf("p%d", i)
		probeStdioServer(t, d, n, map[string]string{"PROBE_INIT_MS": "100"}, types.SessionModeStateless)
		names = append(names, n)
	}
	probeLoad(t, m, "stdio init=100ms stateless one", names[:1], 1, 4)
	probeLoad(t, m, "stdio init=100ms stateless 8 servers", names, 8, 4)
}
