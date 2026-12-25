package mcp

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/pkg/types"
)

// answers GET with an endpoint event, accepts POSTs, never answers them
func probeHungSSE(t *testing.T) string {
	stop := make(chan struct{})
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			_, _ = io.Copy(io.Discard, r.Body)
			w.WriteHeader(http.StatusAccepted)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(w, "event: endpoint\ndata: /message\n\n")
		w.(http.Flusher).Flush()
		select {
		case <-stop:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(func() { close(stop); ts.CloseClientConnections(); ts.Close() })
	return ts.URL + "/sse"
}

func timed(label string, limit time.Duration, f func(ctx context.Context) error) {
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	b := time.Now()
	err := f(ctx)
	msg := "ok"
	if err != nil {
		msg = err.Error()
		if len(msg) > 90 {
			msg = msg[:90]
		}
	}
	fmt.Printf("ISO   %-52s %-9v %s\n", label, time.Since(b).Round(time.Millisecond), msg)
}

func TestProbeIsolation(t *testing.T) {
	for _, kind := range []string{"http-stateless", "http-stateful", "stdio-stateless", "sse-stateless"} {
		t.Run(kind, func(t *testing.T) {
			m, d := probeService(t)
			mode := types.SessionModeStateless
			if kind == "http-stateful" {
				mode = types.SessionModeStateful
			}
			switch kind {
			case "http-stateless", "http-stateful":
				probeHTTPServer(t, d, "hung", probeHTTPBackend(t, time.Hour, 0), mode)
			case "stdio-stateless":
				probeStdioServer(t, d, "hung", map[string]string{"PROBE_INIT_MS": "3600000"}, mode)
			case "sse-stateless":
				s, err := model.NewSSEServer("hung", "", probeHungSSE(t), "", mode)
				if err != nil {
					t.Fatal(err)
				}
				if err = d.Create(s).Error; err != nil {
					t.Fatal(err)
				}
			}
			fast := probeHTTPBackend(t, 0, 0)
			for _, n := range []string{"b1", "b2"} {
				probeHTTPServer(t, d, n, fast, types.SessionModeStateless)
			}
			probeHTTPServer(t, d, "bs", fast, types.SessionModeStateful)
			ctx, cancel := context.WithCancel(context.Background())
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				b := time.Now()
				_, err := m.InvokeTool(ctx, "hung__echo", nil)
				fmt.Printf("ISO   %-52s %-9v %v\n", kind+": the hung call itself ended after", time.Since(b).Round(time.Millisecond), err)
			}()
			time.Sleep(200 * time.Millisecond)
			timed(kind+": call unrelated stateless server", 3*time.Second, func(ctx context.Context) error {
				_, err := m.InvokeTool(ctx, "b1__echo", nil)
				return err
			})
			timed(kind+": call unrelated stateful server", 3*time.Second, func(ctx context.Context) error {
				done := make(chan error, 1)
				go func() { _, err := m.InvokeTool(ctx, "bs__echo", nil); done <- err }()
				select {
				case err := <-done:
					return err
				case <-time.After(3 * time.Second):
					return fmt.Errorf("still blocked after 3s")
				}
			})
			probeContract(t, m, kind)
			cancel()
			wg.Wait()
			_ = os.Getpid
		})
	}
}
