package mcp

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/pkg/types"
	"github.com/stretchr/testify/require"
)

const legacyRichTool = `{"name":"rich","title":"Rich tool","description":"example",
	"inputSchema":{"type":"object","oneOf":[{"required":["text"]}]},
	"outputSchema":{"type":"object","patternProperties":{"^result":{"type":"string"}}},
	"annotations":{"title":"Annotation title","readOnlyHint":true},"execution":{"taskSupport":"optional"},"_meta":{"fixture":"metadata"}}`

const legacySecondTool = `{"name":"second","inputSchema":{"type":"object"}}`

func legacyToolServer(t *testing.T, secondTool string) *model.McpServer {
	t.Helper()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			ID     json.RawMessage
			Method string
			Params struct{ Cursor string }
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		if len(request.ID) == 0 {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		response := map[string]any{"jsonrpc": "2.0", "id": request.ID}
		switch {
		case request.Method == "initialize":
			response["result"] = json.RawMessage(`{"protocolVersion":"2025-03-26","serverInfo":{"name":"fixture","version":"1"},"capabilities":{"tools":{}}}`)
		case request.Method == "tools/list" && request.Params.Cursor == "":
			response["result"] = json.RawMessage(`{"tools":[` + legacyRichTool + `],"nextCursor":"next"}`)
		case request.Method == "tools/list" && secondTool == "":
			response["error"] = json.RawMessage(`{"code":-32603,"message":"fixture discovery failure"}`)
		case request.Method == "tools/list":
			response["result"] = json.RawMessage(`{"tools":[` + secondTool + `]}`)
		default:
			t.Errorf("unexpected upstream request %q", request.Method)
			response["error"] = json.RawMessage(`{"code":-32601,"message":"unexpected method"}`)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(response)
	}))
	t.Cleanup(upstream.Close)
	s, err := model.NewStreamableHTTPServer("legacy-tools", "", upstream.URL, "", nil, types.SessionModeStateless)
	require.NoError(t, err)
	return s
}

func TestLegacyRegistrationPublishesServerAndToolsAtomically(t *testing.T) {
	for _, discoveryFails := range []bool{true, false} {
		name := "tool insert rolls back the server and first tool"
		secondTool := legacySecondTool
		if discoveryFails {
			name = "second page error leaves no server"
			secondTool = ""
		}
		t.Run(name, func(t *testing.T) {
			m, db := registrationService(t)
			s := legacyToolServer(t, secondTool)
			if !discoveryFails {
				require.NoError(t, db.Exec(`CREATE TRIGGER reject_second_tool BEFORE INSERT ON tools
					WHEN NEW.name = 'second' BEGIN SELECT RAISE(ABORT, 'fixture tool insert failure'); END`).Error)
			}
			require.Error(t, m.registerMcpServer(context.Background(), s, false))
			var servers, tools int64
			require.NoError(t, db.Unscoped().Model(&model.McpServer{}).Count(&servers).Error)
			require.NoError(t, db.Unscoped().Model(&model.Tool{}).Count(&tools).Error)
			require.Zero(t, servers)
			require.Zero(t, tools)
			require.Nil(t, m.mcpProxyServer.GetTool(s.Name+"__rich"))
			require.Empty(t, m.toolInstances)
		})
	}
}

func TestLegacyRegistrationRejectsDuplicateToolAcrossPages(t *testing.T) {
	m, db := registrationService(t)
	s := legacyToolServer(t, `{"name":"rich","inputSchema":{"type":"object"}}`)
	require.ErrorContains(t, m.registerMcpServer(context.Background(), s, false), "duplicate tool name")
	var servers, tools int64
	require.NoError(t, db.Unscoped().Model(&model.McpServer{}).Count(&servers).Error)
	require.NoError(t, db.Unscoped().Model(&model.Tool{}).Count(&tools).Error)
	require.Zero(t, servers)
	require.Zero(t, tools)
	require.Nil(t, m.mcpProxyServer.GetTool(s.Name+"__rich"))
	require.Empty(t, m.toolInstances)
}

func TestLegacyRegistrationPreservesFullToolDefinition(t *testing.T) {
	m, db := registrationService(t)
	s := legacyToolServer(t, legacySecondTool)
	require.NoError(t, m.registerMcpServer(context.Background(), s, false))
	var record model.Tool
	require.NoError(t, db.First(&record, "server_id = ? AND name = ?", s.ID, "rich").Error)
	require.JSONEq(t, legacyRichTool, string(record.Definition))

	restarted := registrationServiceForDB(t, db)
	t.Cleanup(restarted.Shutdown)
	name := s.Name + "__rich"
	before := m.mcpProxyServer.GetTool(name)
	after := restarted.mcpProxyServer.GetTool(name)
	require.NotNil(t, before)
	require.NotNil(t, after)
	require.Equal(t, before.Tool, after.Tool)
	require.JSONEq(t, `{"type":"object","oneOf":[{"required":["text"]}]}`, string(after.Tool.RawInputSchema))
	require.JSONEq(t, `{"type":"object","patternProperties":{"^result":{"type":"string"}}}`, string(after.Tool.RawOutputSchema))
	require.Equal(t, "Rich tool", after.Tool.Annotations.Title)
	require.NotNil(t, restarted.mcpProxyServer.GetTool(s.Name+"__second"))
}
