package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	protocol "github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
	"github.com/mcpjungle/mcpjungle/internal/migrations"
	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/internal/service/mcp"
	"github.com/mcpjungle/mcpjungle/internal/telemetry"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func a4Fixture(t *testing.T) (*mcp.MCPService, *gorm.DB, *httptest.Server) {
	gin.SetMode(gin.TestMode)
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "g.db")+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)"), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		t.Fatal(err)
	}
	if err = migrations.Migrate(db); err != nil {
		t.Fatal(err)
	}
	svc, err := mcp.NewMCPService(&mcp.ServiceConfig{DB: db, McpServerInitReqTimeout: 30, McpProxyServer: server.NewMCPServer("p", "1", server.WithToolCapabilities(true)), SseMcpProxyServer: server.NewMCPServer("sse", "1"), Metrics: telemetry.NewNoopCustomMetrics()})
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{mcpService: svc}
	router := gin.New()
	router.POST("/servers", s.registerServerHandler())
	router.GET("/servers", s.listServersHandler())
	srv := httptest.NewServer(router)
	t.Cleanup(srv.Close)
	return svc, db, srv
}

// upstream answers like a normal server; before() runs ahead of each JSON-RPC method.
func a4Upstream(t *testing.T, before func(method string)) string {
	up := server.NewMCPServer("up", "1", server.WithToolCapabilities(false), server.WithPromptCapabilities(false))
	up.AddTool(protocol.NewTool("echo"), func(context.Context, protocol.CallToolRequest) (*protocol.CallToolResult, error) {
		return protocol.NewToolResultText("ok"), nil
	})
	up.AddPrompt(protocol.NewPrompt("p"), nil)
	h := server.NewStreamableHTTPServer(up)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var req struct{ Method string }
		_ = json.Unmarshal(body, &req)
		before(req.Method)
		r.Body = io.NopCloser(bytes.NewReader(body))
		h.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

func a4Counts(db *gorm.DB) string {
	var s, tl, p int64
	db.Model(&model.McpServer{}).Count(&s)
	db.Model(&model.Tool{}).Count(&tl)
	db.Model(&model.Prompt{}).Count(&p)
	return fmt.Sprintf("servers=%d tools=%d prompts=%d", s, tl, p)
}

func TestA4CmpDisconnect(t *testing.T) {
	for _, at := range []string{"tools/list", "prompts/list"} {
		_, db, gw := a4Fixture(t)
		entered, release := make(chan struct{}), make(chan struct{})
		var once sync.Once
		url := a4Upstream(t, func(m string) {
			if m == at {
				once.Do(func() { close(entered); <-release })
			}
		})
		body := fmt.Sprintf(`{"name":"up","transport":"streamable_http","url":%q}`, url)
		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			req, _ := http.NewRequestWithContext(ctx, http.MethodPost, gw.URL+"/servers", bytes.NewBufferString(body))
			req.Header.Set("Content-Type", "application/json")
			if resp, err := http.DefaultClient.Do(req); err == nil {
				resp.Body.Close()
			}
		}()
		<-entered
		cancel()
		time.Sleep(300 * time.Millisecond)
		close(release)
		time.Sleep(500 * time.Millisecond)
		state := a4Counts(db)
		resp, err := http.Post(gw.URL+"/servers", "application/json", bytes.NewBufferString(body))
		if err != nil {
			t.Fatal(err)
		}
		data, _ := io.ReadAll(resp.Body)
		t.Logf("RESULT client left during %s: %s; retry -> %d %.90s", at, state, resp.StatusCode, data)
	}
}

func TestA4CmpParallelCalls(t *testing.T) {
	svc, db, _ := a4Fixture(t)
	const n = 8
	for i := 0; i < n; i++ {
		url := a4Upstream(t, func(m string) {
			if m == "initialize" {
				time.Sleep(300 * time.Millisecond)
			}
		})
		s, _ := model.NewStreamableHTTPServer(fmt.Sprintf("s%d", i), "", url, "", nil, "stateless")
		if err := db.Create(s).Error; err != nil {
			t.Fatal(err)
		}
	}
	start := time.Now()
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := svc.InvokeTool(context.Background(), fmt.Sprintf("s%d__echo", i), nil); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	t.Logf("RESULT %d parallel calls to %d servers, each 300ms to initialize: %v", n, n, time.Since(start).Round(time.Millisecond))
}
