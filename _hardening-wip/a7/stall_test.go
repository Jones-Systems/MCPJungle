package toolgroup_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"

	protocol "github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
	"github.com/mcpjungle/mcpjungle/internal/db"
	"github.com/mcpjungle/mcpjungle/internal/migrations"
	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/internal/service/mcp"
	"github.com/mcpjungle/mcpjungle/internal/service/toolgroup"
	"github.com/mcpjungle/mcpjungle/internal/telemetry"
	"github.com/mcpjungle/mcpjungle/pkg/types"
)

// One administrator registers a 20-tool server / toggles one tool while a client keeps calling an unrelated tool.
func TestA7Stall(t *testing.T) {
	servers, tools, groups, per := envInt("S", 20), envInt("TOOLS", 20), envInt("G", 3), envInt("PER", 10)
	label := os.Getenv("LABEL")
	conn, err := db.NewDBConnection("", filepath.Join(t.TempDir(), "gateway.db"))
	if err != nil {
		t.Fatal(err)
	}
	if err = migrations.Migrate(conn); err != nil {
		t.Fatal(err)
	}
	seed(t, conn, servers, tools, 0, os.Getenv("MANAGED") == "1")
	mkUp := func(n int) *httptest.Server {
		ups := server.NewMCPServer("up", "1", server.WithToolCapabilities(true))
		for i := 0; i < n; i++ {
			ups.AddTool(protocol.NewToolWithRawSchema(fmt.Sprintf("echo%d", i), "d", []byte(schema(i))), func(context.Context, protocol.CallToolRequest) (*protocol.CallToolResult, error) {
				return protocol.NewToolResultText("ok"), nil
			})
		}
		hs := httptest.NewServer(server.NewStreamableHTTPServer(ups))
		t.Cleanup(hs.Close)
		return hs
	}
	c := &counter{}
	conn.Logger = c
	ctx := context.WithValue(context.Background(), "mode", model.ModeDev)
	mk := func(n string) *server.MCPServer { return server.NewMCPServer(n, "1", server.WithToolCapabilities(true), server.WithToolFilter(mcp.ProxyToolFilter)) }
	m, err := mcp.NewMCPService(&mcp.ServiceConfig{DB: conn, McpProxyServer: mk("p"), SseMcpProxyServer: mk("s"), Metrics: telemetry.NewNoopCustomMetrics(), McpServerInitReqTimeout: 5})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Shutdown()
	reg := func(name string, n int) {
		s, err := model.NewStreamableHTTPServer(name, "", mkUp(n).URL+"/mcp", "", nil, types.SessionModeStateless)
		if err != nil {
			t.Fatal(err)
		}
		if err = m.RegisterMcpServerWithOAuthSupport(ctx, &types.RegisterServerInput{Name: name}, s, false, ""); err != nil {
			t.Fatal(err)
		}
	}
	reg("callee", 1)
	tg, err := toolgroup.NewToolGroupService(conn, m)
	if err != nil {
		t.Fatal(err)
	}
	for g := 0; g < groups; g++ {
		names := []string{}
		for i := 0; i < per; i++ {
			names = append(names, fmt.Sprintf("srv%03d", (g*7+i)%servers))
		}
		raw, _ := json.Marshal(names)
		if err := tg.CreateToolGroup(&model.ToolGroup{Name: fmt.Sprintf("g%d", g), IncludedServers: raw}); err != nil {
			t.Fatal(err)
		}
	}
	during := func(op string, f func()) {
		stop := make(chan struct{})
		var wg sync.WaitGroup
		var lat []time.Duration
		ready := make(chan struct{})
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				start := time.Now()
				req := protocol.CallToolRequest{}
				req.Params.Name = "callee__echo0"
				if _, err := m.MCPProxyToolCallHandler(ctx, req); err != nil {
					t.Error(err)
					return
				}
				lat = append(lat, time.Since(start))
				if i == 20 {
					close(ready)
				}
			}
		}()
		<-ready
		before := c.n.Load()
		start := time.Now()
		f()
		d := time.Since(start)
		q := c.n.Load() - before
		close(stop)
		wg.Wait()
		sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
		t.Logf("RESULT %-5s S=%d x%d groups=%d(%d servers) %-26s took=%-9s queries(incl. caller)=%-6d concurrent call: median=%s max=%s", label, servers, tools, groups, per, op, d.Round(100*time.Microsecond), q, lat[len(lat)/2].Round(10*time.Microsecond), lat[len(lat)-1].Round(100*time.Microsecond))
	}
	during("register 20-tool server", func() { reg("fresh", 20) })
	during("disable server (20 tools)", func() {
		if _, err := m.DisableTools("srv001"); err != nil {
			t.Fatal(err)
		}
	})
	during("enable server (20 tools)", func() {
		if _, err := m.EnableTools("srv001"); err != nil {
			t.Fatal(err)
		}
	})
}
