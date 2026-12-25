package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	protocol "github.com/mark3labs/mcp-go/mcp"
	proxy "github.com/mark3labs/mcp-go/server"
	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/pkg/types"
)

func a7JSON(t *testing.T, v any) any {
	raw, ok := v.(string)
	if !ok {
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		raw = string(b)
	}
	d := json.NewDecoder(strings.NewReader(raw))
	d.UseNumber()
	var out any
	if err := d.Decode(&out); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestA7Schemas(t *testing.T) {
	big := `{"type":"object","properties":{"x":{"enum":["` + strings.Repeat(strings.Repeat("v", 90)+`","`, 40000) + `z"]}}}`
	cases := map[string]string{
		"full":             `{"name":"t","description":"a <b> & é \u2028","inputSchema":{"type":"object","$schema":"https://json-schema.org/draft/2020-12/schema","$defs":{"n":{"type":"integer","maximum":9007199254740993}},"properties":{"a":{"$ref":"#/$defs/n"},"b":true},"allOf":[{"required":["a"]}],"unevaluatedProperties":false},"outputSchema":{"type":"object","oneOf":[{"properties":{"ok":{"const":true}}}]},"annotations":{"title":"T","readOnlyHint":true,"destructiveHint":false,"idempotentHint":true,"openWorldHint":false},"_meta":{"openai/x":{"a":[1,2]},"k":null},"icons":[{"src":"https://x/y.png","mimeType":"image/png","sizes":["48x48"]}],"execution":{"taskSupport":"forbidden"}}`,
		"title":            `{"name":"t","title":"Nice title","inputSchema":{"type":"object"}}`,
		"minimal":          `{"name":"t","inputSchema":{"type":"object"}}`,
		"empty-input":      `{"name":"t","inputSchema":{}}`,
		"definitions-key":  `{"name":"t","inputSchema":{"type":"object","definitions":{"n":{"type":"integer"}},"properties":{"a":{"$ref":"#/definitions/n"}}}}`,
		"output-null":      `{"name":"t","inputSchema":{"type":"object"},"outputSchema":null}`,
		"output-empty":     `{"name":"t","inputSchema":{"type":"object"},"outputSchema":{}}`,
		"output-true":      `{"name":"t","inputSchema":{"type":"object"},"outputSchema":true}`,
		"output-string":    `{"name":"t","inputSchema":{"type":"object"},"outputSchema":{"type":"string"}}`,
		"output-type-list": `{"name":"t","inputSchema":{"type":"object"},"outputSchema":{"type":["object","null"]}}`,
		"input-null":       `{"name":"t","inputSchema":null}`,
		"input-true":       `{"name":"t","inputSchema":true}`,
		"input-missing":    `{"name":"t"}`,
		"input-type-list":  `{"name":"t","inputSchema":{"type":["object"]}}`,
		"props-null":       `{"name":"t","inputSchema":{"type":"object","properties":null,"required":null}}`,
		"annotations-null": `{"name":"t","inputSchema":{"type":"object"},"annotations":null,"_meta":null,"icons":null,"description":null}`,
		"huge":             `{"name":"t","inputSchema":` + big + `}`,
	}
	for name, raw := range cases {
		t.Run(name, func(t *testing.T) {
			var legacy protocol.Tool
			t.Logf("legacy SDK decode err=%v", json.Unmarshal([]byte(raw), &legacy))
			start := time.Now()
			tool, err := decodeManagedToolDefinition([]byte(raw))
			if err != nil {
				t.Logf("REJECT decode: %v", err)
				return
			}
			record, err := managedToolModel(tool)
			if err != nil {
				t.Logf("REJECT model: %v", err)
				return
			}
			live, err := convertToolModelToMcpObject(&record)
			if err != nil {
				t.Logf("REJECT convert: %v", err)
				return
			}
			again, err := convertToolModelToMcpObject(&record)
			if err != nil || !reflect.DeepEqual(live, again) {
				t.Errorf("unstable %v", err)
			}
			took := time.Since(start)
			got, want := a7JSON(t, live).(map[string]any), a7JSON(t, raw).(map[string]any)
			for k := range want {
				if !reflect.DeepEqual(got[k], want[k]) {
					t.Logf("DIFF %s: got %.200v want %.200v", k, got[k], want[k])
				}
			}
			for k := range got {
				if _, ok := want[k]; !ok {
					t.Logf("EXTRA %s: %v", k, got[k])
				}
			}
			t.Logf("ACCEPT bytes=%d in %s", len(raw), took.Round(time.Microsecond))
		})
	}
}

func a7List(t *testing.T, s *proxy.MCPServer) any {
	ctx := context.WithValue(context.Background(), "mode", model.ModeDev)
	res := s.HandleMessage(ctx, []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
	r, ok := res.(protocol.JSONRPCResponse)
	if !ok {
		t.Fatalf("%v", res)
	}
	return a7JSON(t, r.Result)
}

// Surfaces for a legacy registration whose temporary client could not be proved closed, live and after restart.
func TestA7CleanupFailureSurfaces(t *testing.T) {
	m, db := registrationService(t)
	s := legacyCatalogRows(t, db)
	for _, w := range []legacyCatalogWriter{legacyCatalogWriters[0], legacyCatalogWriters[2]} {
		if err := w.set(m, s, true); err != nil {
			t.Fatal(err)
		}
	}
	tool := model.Tool{Name: "echo", InputSchema: []byte(`{"type":"object"}`), ServerID: s.ID}
	if err := db.Create(&tool).Error; err != nil {
		t.Fatal(err)
	}
	deleted := []string{}
	m.SetToolDeletionCallback(func(n ...string) { deleted = append(deleted, n...) })
	mt := protocol.NewTool("legacy-catalog__echo")
	m.mcpProxyServer.AddTool(mt, m.MCPProxyToolCallHandler)
	m.addToolInstance(mt)
	w := &registrationWorker{cancel: func() {}, done: make(chan struct{}), cleanupErr: errors.New("kill failed")}
	m.registration.workers[s.Name] = w
	m.finishRegistration(s.Name, w, false, errors.New("kill failed"))
	show := func(when string, m *MCPService) {
		p, _ := m.ListPrompts()
		r, _ := m.ListResources()
		pb, _ := m.ListPromptsByServer(s.Name)
		_, err := m.GetPrompt("legacy-catalog__catalog")
		_, err2 := m.GetResource(buildResourceURI(s.Name, "resource://catalog"))
		_, err3 := m.GetTool("legacy-catalog__echo")
		_, err4 := m.GetPromptWithArgs(context.Background(), "legacy-catalog__catalog", nil)
		_, err5 := m.ReadResource(context.Background(), buildResourceURI(s.Name, "resource://catalog"))
		tl, _ := m.ListTools()
		t.Logf("%s: MCP tools=%v prompts=%d resources=%d | REST tools=%d prompts=%d byServer=%d resources=%d | GetTool=%v GetPrompt=%v GetResource=%v | render prompt=%v read resource=%v", when, a7List(t, m.mcpProxyServer).(map[string]any)["tools"], legacyCatalogProxyCount(t, m, true), legacyCatalogProxyCount(t, m, false), len(tl), len(p), len(pb), len(r), err3, err, err2, err4, err5)
	}
	show("live", m)
	t.Logf("live: tool-group deletion callback received %v", deleted)
	restarted := registrationServiceForDB(t, db)
	show("restarted", restarted)
	restarted.Shutdown()
	delete(m.registration.workers, s.Name)
}

// Resolve on a legacy server with prompts and resources: contract says terminal/no later publication.
func TestA7ResolveLegacySurfaces(t *testing.T) {
	m, db := registrationService(t)
	s := legacyCatalogRows(t, db)
	for _, w := range []legacyCatalogWriter{legacyCatalogWriters[0], legacyCatalogWriters[2]} {
		if err := w.set(m, s, true); err != nil {
			t.Fatal(err)
		}
	}
	out, err := m.ResolveRegistration(context.Background(), s.Name, registrationInputFor(t, s))
	t.Logf("resolve=%s err=%v", out, err)
	p, _ := m.ListPrompts()
	r, _ := m.ListResources()
	t.Logf("fenced: MCP prompts=%d resources=%d REST prompts=%d resources=%d", legacyCatalogProxyCount(t, m, true), legacyCatalogProxyCount(t, m, false), len(p), len(r))
	restarted := registrationServiceForDB(t, db)
	defer restarted.Shutdown()
	t.Logf("fenced after restart: MCP prompts=%d resources=%d", legacyCatalogProxyCount(t, restarted, true), legacyCatalogProxyCount(t, restarted, false))
}

func TestA7RestartIdentical(t *testing.T) {
	m, db := registrationService(t)
	s, err := model.NewStdioServer("rich", "", "/fixture/backend", nil, nil, types.SessionModeStateless)
	if err != nil {
		t.Fatal(err)
	}
	s.Enabled = true
	if err = db.Create(s).Error; err != nil {
		t.Fatal(err)
	}
	def, _ := registrationDefinitionFromServer(s)
	if err = db.Create(&model.RegistrationLifecycle{Name: s.Name, Definition: def, ServerID: s.ID, State: "ready"}).Error; err != nil {
		t.Fatal(err)
	}
	for i, raw := range []string{
		`{"name":"rich","description":"a <b> & é","inputSchema":{"type":"object","$defs":{"n":{"maximum":9007199254740993}},"allOf":[{"required":["a"]}]},"outputSchema":{"type":"object","oneOf":[{}]},"annotations":{"title":"T","readOnlyHint":true},"_meta":{"a":{"b":[1]}},"icons":[{"src":"x"}]}`,
		`{"name":"off","inputSchema":{"type":"object"}}`} {
		tool, err := decodeManagedToolDefinition([]byte(raw))
		if err != nil {
			t.Fatal(err)
		}
		rec, err := managedToolModel(tool)
		if err != nil {
			t.Fatal(err)
		}
		rec.ServerID = s.ID
		if err = db.Create(&rec).Error; err != nil {
			t.Fatal(err)
		}
		pub, err := convertToolModelToMcpObject(&rec)
		if err != nil {
			t.Fatal(err)
		}
		pub.Name = mergeServerToolNames(s.Name, rec.Name)
		m.mcpProxyServer.AddTools(proxy.ServerTool{Tool: pub, Handler: m.MCPProxyToolCallHandler})
		m.addToolInstance(pub)
		if i == 1 {
			if _, err = m.DisableTools(pub.Name); err != nil {
				t.Fatal(err)
			}
		}
	}
	live := a7List(t, m.mcpProxyServer)
	if _, err = m.DisableTools("rich__rich"); err != nil {
		t.Fatal(err)
	}
	if _, err = m.EnableTools("rich__rich"); err != nil {
		t.Fatal(err)
	}
	if toggled := a7List(t, m.mcpProxyServer); !reflect.DeepEqual(live, toggled) {
		t.Errorf("toggle changed definition\n%v\n%v", live, toggled)
	}
	restarted := registrationServiceForDB(t, db)
	defer restarted.Shutdown()
	if after := a7List(t, restarted.mcpProxyServer); !reflect.DeepEqual(live, after) {
		t.Errorf("restart changed definition\n%v\n%v", live, after)
	}
	t.Logf("%v", live)
}
