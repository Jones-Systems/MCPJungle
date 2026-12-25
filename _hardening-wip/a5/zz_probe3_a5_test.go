//go:build linux

package mcp

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	protocol "github.com/mark3labs/mcp-go/mcp"
	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/pkg/types"
)

const a5PyServer = `
import sys, json
for line in sys.stdin:
    r = json.loads(line)
    if "id" not in r: continue
    m = r["method"]
    if m == "initialize": x = {"protocolVersion":"2025-03-26","serverInfo":{"name":"py","version":"1"},"capabilities":{"tools":{}}}
    elif m == "tools/list": x = {"tools":[{"name":"echo","inputSchema":{"type":"object"}}]}
    else: x = {"content":[]}
    print(json.dumps({"jsonrpc":"2.0","id":r["id"],"result":x}), flush=True)
`
const a5NodeServer = `
const rl=require('readline').createInterface({input:process.stdin});
TIMER
rl.on('line',l=>{const r=JSON.parse(l); if(r.id===undefined) return; let x={content:[]};
if(r.method==='initialize') x={protocolVersion:'2025-03-26',serverInfo:{name:'n',version:'1'},capabilities:{tools:{}}};
if(r.method==='tools/list') x={tools:[{name:'echo',inputSchema:{type:'object'}}]};
process.stdout.write(JSON.stringify({jsonrpc:'2.0',id:r.id,result:x})+'\n');});
`

func TestA5CallBreakdown(t *testing.T) {
	mk := func(name string, cmd string, args ...string) *model.McpServer {
		p, err := exec.LookPath(cmd)
		if err != nil {
			return nil
		}
		s, err := model.NewStdioServer(name, "", p, args, nil, types.SessionModeStateless)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	cases := []struct {
		n int
		s *model.McpServer
	}{
		{100, a5Server(t, "go", "plain", types.SessionModeStateless)},
		{30, mk("python", "python3", "-c", a5PyServer)},
		{20, mk("node", "node", "-e", strings.Replace(a5NodeServer, "TIMER", "", 1))},
		{3, mk("node-with-timer", "node", "-e", strings.Replace(a5NodeServer, "TIMER", "setInterval(()=>{},1000);", 1))},
		{3, a5Server(t, "go-ignore-eof", "ignoreeof", types.SessionModeStateless)},
		{2, a5Server(t, "go-ignore-eof-term", "ignoreeof,ignoreterm", types.SessionModeStateless)},
	}
	m, _ := registrationService(t)
	for _, c := range cases {
		if c.s == nil {
			continue
		}
		var init, call, cl time.Duration
		for i := 0; i < c.n; i++ {
			a := time.Now()
			conn, err := runStdioServer(context.Background(), c.s, 10)
			if err != nil {
				t.Fatal(err)
			}
			b := time.Now()
			r := protocol.CallToolRequest{}
			r.Params.Name = "echo"
			if _, err := conn.CallTool(context.Background(), r); err != nil {
				t.Fatal(err)
			}
			d := time.Now()
			_ = conn.Close()
			e := time.Now()
			init += b.Sub(a)
			call += d.Sub(b)
			cl += e.Sub(d)
		}
		n := time.Duration(c.n)
		if err := m.db.Create(c.s).Error; err != nil {
			t.Fatal(err)
		}
		a := time.Now()
		for i := 0; i < c.n; i++ {
			if _, err := m.InvokeTool(context.Background(), c.s.Name+"__echo", nil); err != nil {
				t.Fatal(err)
			}
		}
		t.Logf("%-18s spawn+init %v  call %v  close %v | InvokeTool %v", c.s.Name, (init / n).Round(10*time.Microsecond), (call / n).Round(10*time.Microsecond), (cl / n).Round(10*time.Microsecond), (time.Since(a) / n).Round(10*time.Microsecond))
	}
	st := time.Now()
	for i := 0; i < 500; i++ {
		m.registrationReady(context.Background(), "go")
		m.GetMcpServer("go")
	}
	t.Logf("gateway DB work per call: %v", time.Since(st)/500)
}

func TestA5Concurrency(t *testing.T) {
	m, _ := registrationService(t)
	const n = 8
	var ss []*model.McpServer
	exe, _ := os.Executable()
	for i := 0; i < n; i++ {
		s, _ := model.NewStdioServer(fmt.Sprintf("slow%d", i), "", "/bin/sh", []string{"-c", "sleep 0.3; exec " + exe + " -test.run='^TestA5Child$'"}, map[string]string{"A5_CHILD": "plain"}, types.SessionModeStateless)
		if err := m.db.Create(s).Error; err != nil {
			t.Fatal(err)
		}
		ss = append(ss, s)
	}
	run := func(f func(s *model.McpServer) error) time.Duration {
		var wg sync.WaitGroup
		st := time.Now()
		for _, s := range ss {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := f(s); err != nil {
					t.Error(err)
				}
			}()
		}
		wg.Wait()
		return time.Since(st).Round(time.Millisecond)
	}
	one := func(s *model.McpServer) error {
		_, err := m.InvokeTool(context.Background(), s.Name+"__echo", nil)
		return err
	}
	t.Logf("8 parallel calls to 8 servers (300 ms startup), registration storage on: %v", run(one))
	m.registration.storage = false
	t.Logf("same, gate bypassed (upstream path): %v", run(one))
	m.registration.storage = true
}

// ResolveRegistration against an in-flight, well-behaved child waiting on stdin.
func TestA5ResolveInflight(t *testing.T) {
	m, _ := registrationService(t)
	bad, n := 0, 100
	for i := 0; i < n; i++ {
		s := a5Server(t, fmt.Sprintf("inflight-%d", i), "nolist", types.SessionModeStateless)
		in := registrationInputFor(t, s)
		done := make(chan struct{})
		go func() { m.RegisterManagedMcpServer(context.Background(), in, s); close(done) }()
		time.Sleep(40 * time.Millisecond)
		if _, err := m.ResolveRegistration(context.Background(), s.Name, in); err != nil {
			bad++
			if bad == 1 {
				t.Logf("first failure: %v", err)
			}
		}
		<-done
		delete(m.registration.workers, s.Name)
	}
	t.Logf("resolve during discovery: %d/%d never reach a terminal receipt", bad, n)
}

// A stateful child that crashed before deregistration.
func TestA5StatefulCrashed(t *testing.T) {
	m, _ := registrationService(t)
	s := a5Server(t, "crashed", "diecall", types.SessionModeStateful)
	in := registrationInputFor(t, s)
	if err := m.RegisterManagedMcpServer(context.Background(), in, s); err != nil {
		t.Fatal(err)
	}
	_, err := m.InvokeTool(context.Background(), "crashed__echo", nil)
	t.Logf("call: %v; session retained=%v", err, m.sessionManager.HasSession("crashed"))
	if _, err := m.sessionManager.GetOrCreateSession(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	c := m.sessionManager.sessions["crashed"].Client
	r := protocol.CallToolRequest{}
	r.Params.Name = "echo"
	c.CallTool(context.Background(), r) // backend dies while idle from the manager's view
	err = m.DeregisterMcpServerContext(context.Background(), s.Name)
	t.Logf("delete with dead session: %v", err)
	out, err := m.ResolveRegistration(context.Background(), s.Name, in)
	t.Logf("resolve: %q %v", out, err)
	delete(m.registration.workers, s.Name)
}

// stdin is not read and the request does not fit in the pipe.
func TestA5BlockedWrite(t *testing.T) {
	s := a5Shell(t, "blocked", `read l; printf '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2025-03-26","serverInfo":{"name":"x","version":"1"},"capabilities":{"tools":{}}}}\n'; exec sleep 20`, types.SessionModeStateless)
	c, err := runStdioServer(context.Background(), s, 5)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	r := protocol.CallToolRequest{}
	r.Params.Name = "echo"
	r.Params.Arguments = map[string]any{"x": strings.Repeat("a", 1<<20)}
	done := make(chan error, 1)
	st := time.Now()
	go func() { _, err := c.CallTool(ctx, r); done <- err }()
	select {
	case err := <-done:
		t.Logf("returned after %v: %v", time.Since(st), err)
	case <-time.After(5 * time.Second):
		t.Logf("CallTool still blocked 5 s after start, ctx deadline was 300 ms")
	}
	_ = c.Close()
	t.Logf("after Close: %v", <-done)
}

// A wrapper keeps the real server as a grandchild that ignores EOF.
func TestA5Grandchild(t *testing.T) {
	exe, _ := os.Executable()
	for _, reg := range []bool{false, true} {
		pidfile := t.TempDir() + "/pid"
		s, _ := model.NewStdioServer("wrap", "", "/bin/sh", []string{"-c", exe + " -test.run='^TestA5Child$' ; true"}, map[string]string{"A5_CHILD": "ignoreeof"}, types.SessionModeStateless)
		_ = pidfile
		ctx, cancel := context.WithCancel(context.Background())
		c, err := runStdioServerLifetime(ctx, s, 5, reg)
		if err != nil {
			t.Fatal(err)
		}
		if reg {
			cancel()
		}
		st := time.Now()
		err = (&registrationClientCloser{client: c}).close()
		el := time.Since(st)
		out, _ := exec.Command("pgrep", "-f", "a5/mcp.test -test.run=\\^TestA5Child").CombinedOutput()
		t.Logf("requestLifetime=%v close=%v err=%v surviving grandchildren pids=%q", reg, el.Round(time.Millisecond), err, strings.TrimSpace(string(out)))
		for _, p := range strings.Fields(string(out)) {
			exec.Command("kill", "-9", p).Run()
		}
		cancel()
	}
}
