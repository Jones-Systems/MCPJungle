package e2e_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/stretchr/testify/require"
)

func TestDashboardTogglesNamesContainingSlash(t *testing.T) {
	env := setupE2EServer(t, model.ModeDev)
	upstream := server.NewMCPServer("slash-names", "1", server.WithPromptCapabilities(false))
	upstream.AddTool(mcp.NewTool("repo/create_issue"), func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return mcp.NewToolResultText("created"), nil
	})
	upstream.AddPrompt(mcp.NewPrompt("review/pull_request"), func(context.Context, mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
		return &mcp.GetPromptResult{}, nil
	})
	host := httptest.NewServer(server.NewStreamableHTTPServer(upstream))
	t.Cleanup(host.Close)
	resp := env.do(t, http.MethodPost, "/api/dashboard/servers", map[string]any{
		"name": "github", "transport": "streamable_http", "url": host.URL,
	}, "")
	defer drain(resp)
	require.Equal(t, http.StatusCreated, resp.StatusCode)
	proxy := newMCPProxyClient(t, env, "")

	for _, enabled := range []bool{false, true} {
		for _, entity := range []struct{ route, name string }{
			{"/api/dashboard/tools/enabled", "github__repo/create_issue"},
			{"/api/dashboard/prompts/enabled", "github__review/pull_request"},
		} {
			resp := env.do(t, http.MethodPatch, entity.route, map[string]any{"name": entity.name, "enabled": enabled}, "")
			require.Equal(t, http.StatusOK, resp.StatusCode)
			var result map[string]any
			decodeJSON(t, resp, &result)
			drain(resp)
			require.Equal(t, entity.name, result["name"])
			require.Equal(t, enabled, result["enabled"])
		}
		tools, err := proxy.ListTools(t.Context(), mcp.ListToolsRequest{})
		require.NoError(t, err)
		prompts, err := proxy.ListPrompts(t.Context(), mcp.ListPromptsRequest{})
		require.NoError(t, err)
		if enabled {
			require.Contains(t, toolResultNames(tools.Tools), "github__repo/create_issue")
			require.Contains(t, promptResultNames(prompts.Prompts), "github__review/pull_request")
		} else {
			require.NotContains(t, toolResultNames(tools.Tools), "github__repo/create_issue")
			require.NotContains(t, promptResultNames(prompts.Prompts), "github__review/pull_request")
		}
	}
}

func TestOAuthForceRegistrationKeepsOriginalUntilCallback(t *testing.T) {
	env := setupE2EServer(t, model.ModeDev)
	original := newMockOAuthMCPServer(t)
	initial := startOAuthRegistration(t, env, original.server.URL+"/mcp", false)
	resp := authorizeAndCompleteOAuth(t, env, initial, "")
	defer drain(resp)
	require.Equal(t, http.StatusCreated, resp.StatusCode)
	var oldServer model.McpServer
	require.NoError(t, env.db.Where("name = ?", "oauthsrv").First(&oldServer).Error)

	newUpstream := newMockOAuthMCPServer(t)
	replacement := startOAuthRegistration(t, env, newUpstream.server.URL+"/mcp", true)
	var whilePending model.McpServer
	require.NoError(t, env.db.Where("name = ?", "oauthsrv").First(&whilePending).Error)
	require.Equal(t, oldServer.ID, whilePending.ID)
	require.Equal(t, oldServer.Config, whilePending.Config)

	resp = authorizeAndCompleteOAuth(t, env, replacement, "")
	defer drain(resp)
	require.Equal(t, http.StatusCreated, resp.StatusCode)
	var current model.McpServer
	require.NoError(t, env.db.Where("name = ?", "oauthsrv").First(&current).Error)
	require.False(t, oldServer.CreatedAt.Equal(current.CreatedAt), "replacement should create a new registration")
	require.Contains(t, string(current.Config), newUpstream.server.URL)
}
