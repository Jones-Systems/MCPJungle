package api

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"time"

	"github.com/mark3labs/mcp-go/server"
	"github.com/mcpjungle/mcpjungle/internal/service/mcp"
)

const inboundSessionIdleTTL = time.Hour

type mcpHTTPTransports struct {
	streamableProxy *server.MCPServer
	idleTTL         time.Duration
	streamableMu    sync.Mutex
	streamable      *server.StreamableHTTPServer
	sse             *server.SSEServer
	sessions        *inboundSessionIDs
	lifetime        context.Context
	cancel          context.CancelFunc
}

func newMCPHTTPTransports(streamable, sse *server.MCPServer, groupPath string, idleTTL time.Duration) *mcpHTTPTransports {
	lifetime, cancel := context.WithCancel(context.Background())
	t := &mcpHTTPTransports{streamableProxy: streamable, idleTTL: idleTTL, lifetime: lifetime, cancel: cancel}
	if streamable != nil {
		t.sessions = &inboundSessionIDs{lifetime: lifetime, live: make(map[string]inboundSession)}
	}
	if sse != nil {
		t.sse = server.NewSSEServer(sse,
			server.WithDynamicBasePath(func(*http.Request, string) string { return groupPath }),
			server.WithSSEContextFunc(func(ctx context.Context, _ *http.Request) context.Context {
				return mcp.WithSSETransportLifetime(ctx, lifetime)
			}),
		)
	}
	return t
}

func (t *mcpHTTPTransports) streamableHandler() *server.StreamableHTTPServer {
	t.streamableMu.Lock()
	defer t.streamableMu.Unlock()
	if t.lifetime.Err() != nil {
		return nil
	}
	if t.streamable == nil {
		// The SDK starts its session sweeper during construction.
		t.streamable = server.NewStreamableHTTPServer(t.streamableProxy,
			server.WithSessionIdManager(t.sessions),
			server.WithSessionIdleTTL(t.idleTTL),
		)
	}
	return t.streamable
}

func (t *mcpHTTPTransports) serveStreamable(w http.ResponseWriter, r *http.Request) {
	if t.streamableProxy == nil {
		http.NotFound(w, r)
		return
	}
	if t.lifetime.Err() != nil {
		http.Error(w, "MCP transport is shutting down", http.StatusServiceUnavailable)
		return
	}
	var sessionCtx context.Context
	if r.Method == http.MethodGet {
		id := r.Header.Get(server.HeaderKeySessionID)
		if id == "" {
			// Preserve the SDK's ID allocation for a standalone GET, while
			// keeping its stream tied to the session's expiration.
			id = t.sessions.Generate()
			r = r.Clone(r.Context())
			r.Header.Set(server.HeaderKeySessionID, id)
		}
		sessionCtx = t.sessions.context(id)
		if sessionCtx == nil {
			http.Error(w, "MCP session not found", http.StatusNotFound)
			return
		}
	}
	handler := t.streamableHandler()
	if handler == nil {
		http.Error(w, "MCP transport is shutting down", http.StatusServiceUnavailable)
		return
	}
	t.serve(w, r, handler, sessionCtx)
}

func (t *mcpHTTPTransports) serveSSE(w http.ResponseWriter, r *http.Request) {
	if t.sse == nil {
		http.NotFound(w, r)
		return
	}
	t.serve(w, r, t.sse.SSEHandler(), nil)
}

func (t *mcpHTTPTransports) serveSSEMessage(w http.ResponseWriter, r *http.Request) {
	if t.sse == nil {
		http.NotFound(w, r)
		return
	}
	t.serve(w, r, t.sse.MessageHandler(), nil)
}

func (t *mcpHTTPTransports) serve(w http.ResponseWriter, r *http.Request, handler http.Handler, sessionCtx context.Context) {
	if t.lifetime.Err() != nil {
		http.Error(w, "MCP transport is shutting down", http.StatusServiceUnavailable)
		return
	}
	// The SDK's Shutdown methods cannot close requests served by Gin.
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	stop := context.AfterFunc(t.lifetime, cancel)
	defer stop()
	if sessionCtx != nil {
		stopSession := context.AfterFunc(sessionCtx, cancel)
		defer stopSession()
	}
	handler.ServeHTTP(w, r.WithContext(ctx))
}

func (t *mcpHTTPTransports) shutdown(ctx context.Context) error {
	t.cancel()
	t.streamableMu.Lock()
	streamable := t.streamable
	t.streamableMu.Unlock()
	if t.sessions != nil {
		t.sessions.clear()
	}
	var err error
	if streamable != nil {
		err = streamable.Shutdown(ctx)
	}
	if t.sse != nil {
		err = errors.Join(err, t.sse.Shutdown(ctx))
	}
	return err
}

type inboundSession struct {
	ctx    context.Context
	cancel context.CancelFunc
}

// Keep only live IDs. Both DELETE and the SDK's idle sweeper call Terminate.
// An unknown ID gets a 404, including one issued by a retired group.
type inboundSessionIDs struct {
	mu        sync.RWMutex
	live      map[string]inboundSession
	lifetime  context.Context
	generator server.StatelessGeneratingSessionIdManager
}

func (s *inboundSessionIDs) Generate() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lifetime.Err() != nil {
		return ""
	}
	id := s.generator.Generate()
	ctx, cancel := context.WithCancel(s.lifetime)
	s.live[id] = inboundSession{ctx: ctx, cancel: cancel}
	return id
}

func (s *inboundSessionIDs) Validate(id string) (bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, live := s.live[id]
	return !live, nil
}

func (s *inboundSessionIDs) Terminate(id string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if session, ok := s.live[id]; ok {
		delete(s.live, id)
		session.cancel()
	}
	return false, nil
}

func (s *inboundSessionIDs) context(id string) context.Context {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.live[id].ctx
}

func (s *inboundSessionIDs) clear() {
	s.mu.Lock()
	defer s.mu.Unlock()
	clear(s.live)
}
