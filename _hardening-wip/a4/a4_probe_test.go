package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	protocol "github.com/mark3labs/mcp-go/mcp"
	mcpserver "github.com/mark3labs/mcp-go/server"
	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/pkg/apierrors"
	"github.com/mcpjungle/mcpjungle/pkg/types"
)

func TestA4ProbeOrphanRow(t *testing.T) {
	m, db := registrationService(t)
	s, root := registrationFixture(t, "interrupted", map[string]string{"MCPJUNGLE_FIXTURE_BLOCK_LIST": "1"})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- m.registerMcpServerWithoutOAuth(ctx, s) }()
	waitRegistrationFile(t, filepath.Join(root, "listing"))
	cancel()
	err := <-done
	t.Logf("interrupted register: %v", err)
	var n int64
	db.Model(&model.McpServer{}).Where("name = ?", s.Name).Count(&n)
	tools, _ := m.ListTools()
	t.Logf("server rows=%d tools=%d", n, len(tools))
	again, _ := registrationFixture(t, s.Name, nil)
	t.Logf("retry: %v", m.registerMcpServerWithoutOAuth(context.Background(), again))
}

func TestA4ProbeInvalidNameWaitsForSlot(t *testing.T) {
	m, _ := registrationService(t)
	<-m.registration.createSlot
	defer func() { m.registration.createSlot <- struct{}{} }()
	s, err := model.NewStdioServer("bad__name", "", "/x", nil, nil, types.SessionModeStateless)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	err = m.registerMcpServerWithoutOAuth(ctx, s)
	t.Logf("err=%v invalid=%v after %v", err, errors.Is(err, apierrors.ErrInvalidInput), time.Since(start))
}

func TestA4ProbeFencedCatalogVisible(t *testing.T) {
	m, db := registrationService(t)
	s := legacyCatalogRows(t, db)
	if _, err := m.EnablePrompts(s.Name); err != nil {
		t.Fatal(err)
	}
	if _, err := m.EnableResources(s.Name); err != nil {
		t.Fatal(err)
	}
	if outcome, err := m.ResolveRegistration(context.Background(), s.Name, registrationInputFor(t, s)); err != nil || outcome != "present" {
		t.Fatalf("%s %v", outcome, err)
	}
	p, _ := m.ListPrompts()
	r, _ := m.ListResources()
	t.Logf("after resolve: proxy prompts=%d resources=%d, REST prompts=%d resources=%d", legacyCatalogProxyCount(t, m, true), legacyCatalogProxyCount(t, m, false), len(p), len(r))
	restarted := registrationServiceForDB(t, db)
	defer restarted.Shutdown()
	p, _ = restarted.ListPrompts()
	r, _ = restarted.ListResources()
	t.Logf("after restart: proxy prompts=%d resources=%d, REST prompts=%d resources=%d", legacyCatalogProxyCount(t, restarted, true), legacyCatalogProxyCount(t, restarted, false), len(p), len(r))
}

// The upstream blocks prompts/list; the client goes away during it.
func TestA4ProbePromptsLostOnDisconnect(t *testing.T) {
	m, db := registrationService(t)
	entered := make(chan struct{}, 4)
	release := make(chan struct{})
	up := mcpserver.NewMCPServer("up", "1", mcpserver.WithToolCapabilities(false), mcpserver.WithPromptCapabilities(false), mcpserver.WithResourceCapabilities(false, false))
	up.AddTool(protocol.NewTool("echo"), nil)
	up.AddPrompt(protocol.NewPrompt("p"), nil)
	up.AddResource(protocol.NewResource("res://x", "x"), nil)
	h := mcpserver.NewStreamableHTTPServer(up)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var req struct{ Method string }
		_ = json.Unmarshal(body, &req)
		if req.Method == "prompts/list" {
			entered <- struct{}{}
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		h.ServeHTTP(w, r)
	}))
	defer srv.Close()
	defer close(release)
	s, err := model.NewStreamableHTTPServer("disc", "", srv.URL, "", nil, types.SessionModeStateless)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- m.registerMcpServerWithoutOAuth(ctx, s) }()
	<-entered
	cancel()
	err = <-done
	var a, b, c, d int64
	db.Model(&model.McpServer{}).Count(&a)
	db.Model(&model.Tool{}).Count(&b)
	db.Model(&model.Prompt{}).Count(&c)
	db.Model(&model.Resource{}).Count(&d)
	t.Logf("err=%v servers=%d tools=%d prompts=%d resources=%d", err, a, b, c, d)
}

func TestA4ProbeGateHeldByConnect(t *testing.T) {
	m, _ := registrationService(t)
	fast := mcpserver.NewMCPServer("fast", "1", mcpserver.WithToolCapabilities(false))
	fast.AddTool(protocol.NewTool("echo"), func(context.Context, protocol.CallToolRequest) (*protocol.CallToolResult, error) {
		return protocol.NewToolResultText("ok"), nil
	})
	fastSrv := httptest.NewServer(mcpserver.NewStreamableHTTPServer(fast))
	defer fastSrv.Close()
	stall := make(chan struct{})
	// SSE upstream that opens the stream, gives the endpoint, and never answers initialize.
	hang := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "event: endpoint\ndata: /message?sessionId=1\n\n")
		w.(http.Flusher).Flush()
		select {
		case <-stall:
		case <-r.Context().Done():
		}
	}))
	defer hang.Close()
	defer close(stall)
	f, _ := model.NewStreamableHTTPServer("fast", "", fastSrv.URL, "", nil, types.SessionModeStateless)
	if err := m.registerMcpServerWithoutOAuth(context.Background(), f); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if _, err := m.InvokeTool(context.Background(), "fast__echo", nil); err != nil {
		t.Fatal(err)
	}
	t.Logf("fast tool alone: %v", time.Since(start))
	h, _ := model.NewSSEServer("hang", "", hang.URL, "", types.SessionModeStateless)
	if err := m.db.Create(h).Error; err != nil {
		t.Fatal(err)
	}
	hctx, hcancel := context.WithCancel(context.Background())
	hdone := make(chan struct{})
	go func() { _, _ = m.InvokeTool(hctx, "hang__x", nil); close(hdone) }()
	time.Sleep(200 * time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	start = time.Now()
	_, err := m.InvokeTool(ctx, "fast__echo", nil)
	t.Logf("fast tool while another upstream hangs in initialize: err=%v after %v", err, time.Since(start))
	start = time.Now()
	t.Logf("capability available=%v after %v", m.RegistrationContractAvailable(), time.Since(start))
	hcancel()
	<-hdone
}
