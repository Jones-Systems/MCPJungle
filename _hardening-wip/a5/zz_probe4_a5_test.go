//go:build linux

package mcp

import (
	"context"
	"errors"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"testing"
	"time"

	protocol "github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/pkg/types"
)

func TestA5NetLeaks(t *testing.T) {
	newMCP := func() *server.MCPServer {
		ms := server.NewMCPServer("up", "1", server.WithToolCapabilities(false))
		ms.AddTool(protocol.NewTool("echo"), func(ctx context.Context, r protocol.CallToolRequest) (*protocol.CallToolResult, error) {
			return protocol.NewToolResultText("ok"), nil
		})
		return ms
	}
	settle := func() (int, int) {
		http.DefaultTransport.(*http.Transport).CloseIdleConnections()
		time.Sleep(300 * time.Millisecond)
		runtime.GC()
		return runtime.NumGoroutine(), a5FDs()
	}
	silent := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// net/http notices a closed client only once the body has been read.
		_, _ = io.Copy(io.Discard, r.Body)
		<-r.Context().Done()
	})
	bad := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Error(w, "no", 500) })
	noEndpoint := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	})
	for _, c := range []struct {
		name string
		kind string
		h    http.Handler
		sse  bool
	}{
		{"http-ok", "http", server.NewStreamableHTTPServer(newMCP()), false},
		{"http-silent", "http", silent, false},
		{"http-500", "http", bad, false},
		{"sse-ok", "sse", nil, true},
		{"sse-silent", "sse", silent, true},
		{"sse-500", "sse", bad, true},
		{"sse-no-endpoint", "sse", noEndpoint, true},
	} {
		var up *httptest.Server
		if c.h != nil {
			up = httptest.NewServer(c.h)
		} else {
			up = server.NewTestServer(newMCP())
		}
		var s *model.McpServer
		if c.sse {
			s, _ = model.NewSSEServer("x", "", up.URL+"/sse", "", types.SessionModeStateless)
		} else {
			s, _ = model.NewStreamableHTTPServer("x", "", up.URL+"/mcp", "", nil, types.SessionModeStateless)
		}
		g0, f0 := settle()
		fails := 0
		st := time.Now()
		const n = 60
		for i := 0; i < n; i++ {
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			cl, err := createMcpServerConnectionWithDB(ctx, nil, s, 5, false)
			if err != nil {
				fails++
			} else {
				r := protocol.CallToolRequest{}
				r.Params.Name = "echo"
				if _, err := cl.CallTool(ctx, r); err != nil {
					t.Error(err)
				}
				cl.Close()
			}
			cancel()
		}
		el := time.Since(st) / n
		g1, f1 := settle()
		t.Logf("%-16s n=%d fails=%d goroutines %d->%d fds %d->%d avg %v", c.name, n, fails, g0, g1, f0, f1, el.Round(10*time.Microsecond))
		up.CloseClientConnections()
		up.Close()
	}
}

// Session DELETE that the upstream never answers.
func TestA5HTTPCloseHangs(t *testing.T) {
	inner := server.NewStreamableHTTPServer(server.NewMCPServer("up", "1", server.WithToolCapabilities(true)))
	var auth []string
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			auth = append(auth, r.Header.Get("Authorization"))
			<-r.Context().Done()
			return
		}
		inner.ServeHTTP(w, r)
	}))
	defer up.Close()
	s, _ := model.NewStreamableHTTPServer("x", "", up.URL+"/mcp", "tok", nil, types.SessionModeStateless)
	c, err := createHTTPMcpServerConn(context.Background(), nil, s, 5, false)
	if err != nil {
		t.Fatal(err)
	}
	st := time.Now()
	err = c.Close()
	t.Logf("HTTP Close with unanswered DELETE: %v err=%v; Authorization sent on DELETE=%q", time.Since(st).Round(time.Millisecond), err, auth)
}

// Cancellation at a random moment around start, initialize and success.
func TestA5RandomCancel(t *testing.T) {
	s := a5Server(t, "x", "plain", types.SessionModeStateless)
	for _, reg := range []bool{false, true} {
		ok, failed, cleanup, broken := 0, 0, 0, 0
		for i := 0; i < 250; i++ {
			ctx, cancel := context.WithCancel(context.Background())
			timer := time.AfterFunc(time.Duration(rand.Intn(12000))*time.Microsecond, cancel)
			c, err := runStdioServerLifetime(ctx, s, 5, reg)
			if err != nil {
				failed++
				var ce *ConnectionCleanupError
				if errors.As(err, &ce) {
					cleanup++
				}
				if c != nil {
					t.Error("client returned with error")
				}
			} else {
				ok++
				if !reg {
					// A stateful session must survive the end of its creating request.
					cancel()
					cc, stop := context.WithTimeout(context.Background(), 5*time.Second)
					if _, err := c.ListTools(cc, protocol.ListToolsRequest{}); err != nil {
						broken++
					}
					stop()
				}
				closer, stop := closeOnContext(ctx, c)
				if err := closer.close(); err != nil {
					cleanup++
				}
				stop()
			}
			timer.Stop()
			cancel()
		}
		time.Sleep(200 * time.Millisecond)
		n, z := a5Children()
		t.Logf("requestLifetime=%v ok=%d failed=%d cleanupErrors=%d brokenSessions=%d children=%d zombies=%d goroutines=%d fds=%d", reg, ok, failed, cleanup, broken, n, z, runtime.NumGoroutine(), a5FDs())
	}
}

// SIGCHLD ignored by whatever launched the gateway: does Wait still see the child?
func TestA5SigchldIgnored(t *testing.T) {
	if os.Getenv("A5_INNER") == "1" {
		c, err := runStdioServer(context.Background(), a5Server(t, "x", "plain", types.SessionModeStateless), 5)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("close with inherited SIG_IGN for SIGCHLD: %v", (&registrationClientCloser{client: c}).close())
		return
	}
	exe, _ := os.Executable()
	cmd := exec.Command("/bin/bash", "-c", "trap '' CHLD; exec "+exe+" -test.v -test.run='^TestA5SigchldIgnored$'")
	cmd.Env = append(os.Environ(), "A5_INNER=1")
	out, err := cmd.CombinedOutput()
	for _, l := range strings.Split(string(out), "\n") {
		if strings.Contains(l, "SIG_IGN") {
			t.Log(l, err)
		}
	}
}

// One stdout line without a newline.
func TestA5HugeLine(t *testing.T) {
	s := a5Shell(t, "x", "head -c 200000000 /dev/zero; sleep 5", types.SessionModeStateless)
	var peak uint64
	stop := make(chan struct{})
	go func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
				var ms runtime.MemStats
				runtime.ReadMemStats(&ms)
				if ms.HeapAlloc > peak {
					peak = ms.HeapAlloc
				}
			}
		}
	}()
	st := time.Now()
	_, err := runStdioServer(context.Background(), s, 1)
	close(stop)
	t.Logf("200 MB without newline: peak heap %d MB in %v; err=%.90v", peak>>20, time.Since(st).Round(time.Millisecond), err)
}
