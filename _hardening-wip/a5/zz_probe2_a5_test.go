//go:build linux

package mcp

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	protocol "github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/pkg/types"
)

func a5SSE(t *testing.T) *httptest.Server {
	ms := server.NewMCPServer("sse-up", "1", server.WithToolCapabilities(false))
	ms.AddTool(protocol.NewTool("echo"), func(ctx context.Context, r protocol.CallToolRequest) (*protocol.CallToolResult, error) {
		return protocol.NewToolResultText("ok"), nil
	})
	return server.NewTestServer(ms)
}

func TestA5StatefulSSE(t *testing.T) {
	up := a5SSE(t)
	defer up.Close()
	m, db := registrationService(t)
	s, err := model.NewSSEServer("ssesrv", "", up.URL+"/sse", "", types.SessionModeStateful)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Create(s).Error; err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		st := time.Now()
		_, err := m.InvokeTool(ctx, "ssesrv__echo", nil)
		t.Logf("call %d: %v err=%v", i, time.Since(st).Round(time.Millisecond), err)
		cancel()
	}
}

func a5BlackHole(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var conns []net.Conn
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, c)
			mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		l.Close()
		mu.Lock()
		for _, c := range conns {
			c.Close()
		}
		mu.Unlock()
	})
	return "http://" + l.Addr().String()
}

// One hung SSE (or HTTP) upstream versus a healthy stdio server.
func TestA5HungUpstreamBlocksOthers(t *testing.T) {
	url := a5BlackHole(t)
	for _, kind := range []string{"sse", "http"} {
		t.Run(kind, func(t *testing.T) {
			m, db := registrationService(t) // init timeout 2 s
			var hung *model.McpServer
			var err error
			if kind == "sse" {
				hung, err = model.NewSSEServer("hung", "", url+"/sse", "", types.SessionModeStateless)
			} else {
				hung, err = model.NewStreamableHTTPServer("hung", "", url+"/mcp", "", nil, types.SessionModeStateless)
			}
			if err != nil {
				t.Fatal(err)
			}
			if err := db.Create(hung).Error; err != nil {
				t.Fatal(err)
			}
			healthy := a5Server(t, "healthy", "plain", types.SessionModeStateless)
			if err := m.RegisterManagedMcpServer(context.Background(), registrationInputFor(t, healthy), healthy); err != nil {
				t.Fatal(err)
			}
			st := time.Now()
			_, err = m.InvokeTool(context.Background(), "healthy__echo", nil)
			t.Logf("healthy alone: %v err=%v", time.Since(st).Round(time.Millisecond), err)
			ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
			done := make(chan struct{})
			go func() {
				st := time.Now()
				_, err := m.InvokeTool(ctx, "hung__echo", nil)
				t.Logf("hung call: %v err=%v", time.Since(st).Round(time.Millisecond), err)
				close(done)
			}()
			time.Sleep(100 * time.Millisecond)
			st = time.Now()
			_, err = m.InvokeTool(context.Background(), "healthy__echo", nil)
			t.Logf("healthy during hung %s: %v err=%v", kind, time.Since(st).Round(time.Millisecond), err)
			cancel()
			<-done
		})
	}
}

// Response headers but no endpoint event.
func TestA5SSENoEndpoint(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	defer up.Close()
	s, _ := model.NewSSEServer("ssesrv", "", up.URL+"/sse", "", types.SessionModeStateless)
	st := time.Now()
	_, err := createSSEMcpServerConn(context.Background(), nil, s, false)
	t.Logf("no endpoint: %v err=%v", time.Since(st).Round(time.Millisecond), err)
}
