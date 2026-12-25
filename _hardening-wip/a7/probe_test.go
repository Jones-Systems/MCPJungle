package toolgroup_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync/atomic"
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
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type counter struct{ n atomic.Int64 }

func (c *counter) LogMode(logger.LogLevel) logger.Interface      { return c }
func (c *counter) Info(context.Context, string, ...interface{})  {}
func (c *counter) Warn(context.Context, string, ...interface{})  {}
func (c *counter) Error(context.Context, string, ...interface{}) {}
func (c *counter) Trace(context.Context, time.Time, func() (string, int64), error) {
	c.n.Add(1)
}

func envInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil {
		return v
	}
	return def
}

func schema(i int) string {
	return fmt.Sprintf(`{"type":"object","properties":{"path":{"type":"string","description":"Absolute path of the file number %d to operate on, inside an allowed directory"},"query":{"type":"string","description":"Search expression used to select the matching entries"},"limit":{"type":"integer","minimum":1,"maximum":500,"description":"Maximum number of entries"},"options":{"type":"object","properties":{"recursive":{"type":"boolean"},"depth":{"type":"integer"},"exclude":{"type":"array","items":{"type":"string"}}}}},"required":["path"]}`, i)
}

func seed(t *testing.T, conn *gorm.DB, servers, tools, tombstones int, managed bool) {
	t.Helper()
	managed = managed && conn.Migrator().HasTable("registration_lifecycles")
	err := conn.Transaction(func(tx *gorm.DB) error {
		for i := 0; i < servers; i++ {
			s, err := model.NewStdioServer(fmt.Sprintf("srv%03d", i), "", "/bin/fixture", []string{"a", "b"}, map[string]string{"K": "v"}, types.SessionModeStateless)
			if err != nil {
				return err
			}
			s.Enabled = true
			if err = tx.Create(s).Error; err != nil {
				return err
			}
			rows := make([]model.Tool, tools)
			for j := range rows {
				rows[j] = model.Tool{ServerID: s.ID, Name: fmt.Sprintf("tool%02d", j), Enabled: true, Description: "Reads something and returns a structured result for the caller", InputSchema: []byte(schema(j)), Annotations: []byte(`{"readOnlyHint":true}`)}
			}
			if err = tx.Create(&rows).Error; err != nil {
				return err
			}
			if managed {
				for j := range rows {
					def := fmt.Sprintf(`{"name":"tool%02d","description":"Reads something and returns a structured result for the caller","inputSchema":%s,"outputSchema":%s,"annotations":{"readOnlyHint":true}}`, j, schema(j), schema(j))
					if err = tx.Exec("UPDATE tools SET definition=? WHERE id=?", def, rows[j].ID).Error; err != nil {
						return err
					}
				}
				if err = tx.Exec("INSERT INTO registration_lifecycles(name,definition,server_id,state,fenced,cleanup_pending) VALUES(?,?,?,'ready',0,0)", s.Name, lifecycleDefinition(t, s), s.ID).Error; err != nil {
					return err
				}
			}
		}
		if conn.Migrator().HasTable("registration_lifecycles") {
			for i := 0; i < tombstones; i++ {
				if err := tx.Exec("INSERT INTO registration_lifecycles(name,definition,server_id,state,fenced,cleanup_pending) VALUES(?,?,0,'retired',1,0)", fmt.Sprintf("codex-0123456789abcdef-%06d", i), `{"name":"codex-0123456789abcdef","transport":"stdio","description":"","command":"/usr/local/bin/node","args":["/opt/some/long/path/to/an/mcp/server/index.js","--state-dir","/tmp/session"],"env":{"A":"b","HOME":"/home/user"},"session_mode":"stateful"}`).Error; err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

type measured struct {
	n int64
	d time.Duration
}

func measure(c *counter, reps int, f func()) measured {
	ds := make([]time.Duration, 0, reps)
	var n int64
	for i := 0; i < reps; i++ {
		before := c.n.Load()
		start := time.Now()
		f()
		ds = append(ds, time.Since(start))
		n = c.n.Load() - before
	}
	sort.Slice(ds, func(i, j int) bool { return ds[i] < ds[j] })
	return measured{n, ds[len(ds)/2]}
}

func list(t *testing.T, s *server.MCPServer, ctx context.Context) int {
	res := s.HandleMessage(ctx, json.RawMessage(`{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}`))
	r, ok := res.(protocol.JSONRPCResponse)
	if !ok {
		t.Fatalf("unexpected %T %v", res, res)
	}
	switch v := r.Result.(type) {
	case protocol.ListToolsResult:
		return len(v.Tools)
	case *protocol.ListToolsResult:
		return len(v.Tools)
	}
	t.Fatalf("unexpected result %T", r.Result)
	return 0
}

func TestA7Probe(t *testing.T) {
	servers, tools, tombs := envInt("S", 50), envInt("TOOLS", 20), envInt("TOMBS", 0)
	managed := os.Getenv("MANAGED") == "1"
	label := os.Getenv("LABEL")
	conn, err := db.NewDBConnection("", filepath.Join(t.TempDir(), "gateway.db"))
	if err != nil {
		t.Fatal(err)
	}
	if err = migrations.Migrate(conn); err != nil {
		t.Fatal(err)
	}
	seed(t, conn, servers, tools, tombs, managed)
	ups := server.NewMCPServer("up", "1", server.WithToolCapabilities(true))
	ups.AddTool(protocol.NewTool("echo"), func(context.Context, protocol.CallToolRequest) (*protocol.CallToolResult, error) {
		return protocol.NewToolResultText("ok"), nil
	})
	hs := httptest.NewServer(server.NewStreamableHTTPServer(ups))
	defer hs.Close()
	callee, err := model.NewStreamableHTTPServer("callee", "", hs.URL+"/mcp", "", nil, types.SessionModeStateless)
	if err != nil {
		t.Fatal(err)
	}
	if err = conn.Create(callee).Error; err != nil {
		t.Fatal(err)
	}
	if err = conn.Create(&model.Tool{ServerID: callee.ID, Name: "echo", Enabled: true, InputSchema: []byte(`{"type":"object","properties":{}}`)}).Error; err != nil {
		t.Fatal(err)
	}
	c := &counter{}
	conn.Logger = c
	ctx := context.WithValue(context.Background(), "mode", model.ModeDev)
	mk := func(n string) *server.MCPServer {
		return server.NewMCPServer(n, "1", server.WithToolCapabilities(true), server.WithToolFilter(mcp.ProxyToolFilter))
	}
	report := func(op string, m measured) {
		t.Logf("RESULT %-6s S=%-3d tools=%d tomb=%-5d managed=%-5v %-34s queries=%-6d median=%s", label, servers, tools, tombs, managed, op, m.n, m.d.Round(10*time.Microsecond))
	}
	var m *mcp.MCPService
	var proxy *server.MCPServer
	report("startup NewMCPService", measure(c, envInt("REPS_START", 3), func() {
		if m != nil {
			m.Shutdown()
		}
		proxy = mk("p")
		var err error
		m, err = mcp.NewMCPService(&mcp.ServiceConfig{DB: conn, McpProxyServer: proxy, SseMcpProxyServer: mk("s"), Metrics: telemetry.NewNoopCustomMetrics(), McpServerInitReqTimeout: 5})
		if err != nil {
			t.Fatal(err)
		}
	}))
	want := servers*tools + 1
	reps := envInt("REPS", 7)
	report("MCP tools/list /mcp", measure(c, reps, func() {
		if n := list(t, proxy, ctx); n != want {
			t.Fatalf("listed %d want %d", n, want)
		}
	}))
	report("REST ListTools", measure(c, reps, func() {
		l, err := m.ListTools()
		if err != nil || len(l) != want {
			t.Fatal(len(l), err)
		}
	}))
	report("ListToolsByServer", measure(c, 50, func() {
		if l, err := m.ListToolsByServer("srv001"); err != nil || len(l) != tools {
			t.Fatal(err)
		}
	}))
	report("GetTool", measure(c, 100, func() {
		if _, err := m.GetTool("srv001__tool01"); err != nil {
			t.Fatal(err)
		}
	}))
	report("GetToolInstance", measure(c, 100, func() {
		if _, ok := m.GetToolInstance("srv001__tool01"); !ok {
			t.Fatal("missing")
		}
	}))
	tg, err := toolgroup.NewToolGroupService(conn, m)
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, servers)
	for i := range names {
		names[i] = fmt.Sprintf("srv%03d", i)
	}
	all, _ := json.Marshal(names)
	k := 0
	report("CreateToolGroup (all servers)", measure(c, 3, func() {
		k++
		if err := tg.CreateToolGroup(&model.ToolGroup{Name: fmt.Sprintf("g%d", k), IncludedServers: all}); err != nil {
			t.Fatal(err)
		}
	}))
	gs, _ := tg.GetToolGroupMCPServer("g1")
	report("MCP tools/list group", measure(c, reps, func() {
		if n := list(t, gs, ctx); n != want-1 {
			t.Fatalf("listed %d", n)
		}
	}))
	report("ResolveEffectiveTools group", measure(c, reps, func() {
		if l, err := tg.ResolveEffectiveTools("g1"); err != nil || len(l) != want-1 {
			t.Fatal(err)
		}
	}))
	report("startup NewToolGroupService(3 g)", measure(c, 3, func() {
		if _, err := toolgroup.NewToolGroupService(conn, m); err != nil {
			t.Fatal(err)
		}
	}))
	report("tool call (stateless HTTP)", measure(c, 20, func() {
		req := protocol.CallToolRequest{}
		req.Params.Name = "callee__echo"
		if _, err := m.MCPProxyToolCallHandler(ctx, req); err != nil {
			t.Fatal(err)
		}
	}))
	report("DisableTools+EnableTools 1 tool", measure(c, 3, func() {
		if _, err := m.DisableTools("srv001__tool01"); err != nil {
			t.Fatal(err)
		}
		if _, err := m.EnableTools("srv001__tool01"); err != nil {
			t.Fatal(err)
		}
	}))
	m.Shutdown()
}
