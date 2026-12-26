package e2e_test

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/pkg/types"
	"github.com/stretchr/testify/require"
	"gorm.io/datatypes"
)

func TestDashboardRootServedInDevMode(t *testing.T) {
	env := setupE2EServer(t, model.ModeDev)

	resp := env.do(t, http.MethodGet, "/", nil, "")
	defer drain(resp)

	require.Equal(t, http.StatusOK, resp.StatusCode)
	body := readBody(t, resp)
	require.Contains(t, body, "MCPJungle Dashboard")
}

func TestDashboardRootServedInEnterpriseMode(t *testing.T) {
	env := setupE2EServer(t, model.ModeEnterprise)
	resp := env.do(t, http.MethodGet, "/", nil, "")
	defer drain(resp)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Contains(t, resp.Header.Get("Content-Type"), "text/html")
	body := readBody(t, resp)
	require.Contains(t, body, "MCPJungle Dashboard")
	_, asset, ok := strings.Cut(body, `src="/assets/`)
	require.True(t, ok)
	name, _, ok := strings.Cut(asset, `"`)
	require.True(t, ok)
	script := env.do(t, http.MethodGet, "/assets/"+name, nil, "")
	defer drain(script)
	require.Equal(t, http.StatusOK, script.StatusCode)
	require.Contains(t, script.Header.Get("Content-Type"), "javascript")
}

func TestDashboardEnterpriseAccess(t *testing.T) {
	env := setupE2EServer(t, model.ModeEnterprise)
	clientToken := createMcpClient(t, env, "dashboard-client", []string{"*"})
	for _, prefix := range []string{"/api/dashboard", "/api/v0/dashboard"} {
		for _, route := range []struct{ method, path string }{
			{"GET", "/overview"}, {"GET", "/diagnostics"}, {"POST", "/servers"},
			{"PATCH", "/tools/enabled"}, {"DELETE", "/tool-groups/example"},
			{"GET", "/oauth/callback"}, {"GET", "/oauth/session/example"}, {"DELETE", "/oauth/session/example"},
		} {
			for _, tc := range []struct {
				token string
				want  int
			}{
				{"", http.StatusUnauthorized}, {"unknown", http.StatusUnauthorized},
				{env.userToken, http.StatusForbidden}, {clientToken, http.StatusForbidden},
			} {
				resp := env.do(t, route.method, prefix+route.path, nil, tc.token)
				drain(resp)
				require.Equal(t, tc.want, resp.StatusCode, "%s %s%s", route.method, prefix, route.path)
			}
		}

		resp := env.do(t, http.MethodGet, prefix+"/overview", nil, env.adminToken)
		require.Equal(t, http.StatusOK, resp.StatusCode)
		var overview struct{ Mode string }
		decodeJSON(t, resp, &overview)
		drain(resp)
		require.Equal(t, "enterprise", overview.Mode)
	}
}

func TestDashboardCrossOriginDenied(t *testing.T) {
	for _, mode := range []model.ServerMode{model.ModeDev, model.ModeEnterprise} {
		env := setupE2EServer(t, mode)
		for _, prefix := range []string{"/api/dashboard", "/api/v0/dashboard"} {
			for _, route := range []struct{ method, path string }{
				{"GET", "/overview"}, {"POST", "/servers"}, {"GET", "/oauth/callback?state=test"},
			} {
				req, err := http.NewRequest(route.method, env.baseURL+prefix+route.path, nil)
				require.NoError(t, err)
				req.Header.Set("Origin", "https://other.example")
				if mode == model.ModeEnterprise {
					req.Header.Set("Authorization", "Bearer "+env.adminToken)
				}
				resp, err := http.DefaultClient.Do(req)
				require.NoError(t, err)
				drain(resp)
				require.Equal(t, http.StatusForbidden, resp.StatusCode, "%s %s%s", mode, prefix, route.path)
			}
		}
	}
}

func TestDashboardAPIEmptyStates(t *testing.T) {
	env := setupE2EServer(t, model.ModeDev)

	overviewResp := env.do(t, http.MethodGet, "/api/dashboard/overview", nil, "")
	defer drain(overviewResp)
	require.Equal(t, http.StatusOK, overviewResp.StatusCode)

	var overview map[string]any
	decodeJSON(t, overviewResp, &overview)
	require.Equal(t, float64(0), overview["server_count"])
	require.NotNil(t, overview["empty_state"])

	serversResp := env.do(t, http.MethodGet, "/api/dashboard/servers", nil, "")
	defer drain(serversResp)
	require.Equal(t, http.StatusOK, serversResp.StatusCode)

	var servers map[string]any
	decodeJSON(t, serversResp, &servers)
	require.Empty(t, servers["servers"])
	require.NotNil(t, servers["empty_state"])
}

func TestDashboardAPIValidJSON(t *testing.T) {
	env := setupE2EServer(t, model.ModeDev)
	registerEverythingServer(t, env, "")

	paths := []string{
		"/api/dashboard/overview",
		"/api/dashboard/servers",
		"/api/dashboard/tools",
		"/api/dashboard/tool-groups",
		"/api/dashboard/prompts",
		"/api/dashboard/resources",
		"/api/dashboard/diagnostics",
	}

	for _, path := range paths {
		resp := env.do(t, http.MethodGet, path, nil, "")
		require.Equal(t, http.StatusOK, resp.StatusCode, path)
		var payload any
		decodeJSON(t, resp, &payload)
		drain(resp)
		require.NotNil(t, payload, path)
	}
}

func TestDashboardServerSummariesDoNotExposeSecrets(t *testing.T) {
	env := setupE2EServer(t, model.ModeDev)

	serverModel, err := model.NewStreamableHTTPServer(
		"secret-http",
		"contains a token",
		"https://example.com/mcp?api_key=top-secret",
		"bearer-token-value",
		map[string]string{
			"Authorization": "Bearer custom-secret",
			"X-Team":        "local-dev",
		},
		"",
	)
	require.NoError(t, err)
	require.NoError(t, env.db.Create(serverModel).Error)

	resp := env.do(t, http.MethodGet, "/api/dashboard/servers", nil, "")
	defer drain(resp)
	require.Equal(t, http.StatusOK, resp.StatusCode)

	body := readBody(t, resp)
	require.NotContains(t, body, "bearer-token-value")
	require.NotContains(t, body, "custom-secret")
	require.NotContains(t, body, "api_key=top-secret")
	require.NotContains(t, strings.ToLower(body), "authorization")
	require.Contains(t, body, "\"header_keys\":[\"X-Team\"]")
}

func TestDashboardMutationsAndProxyExposure(t *testing.T) {
	env := setupE2EServer(t, model.ModeDev)

	registerResp := env.do(t, http.MethodPost, "/api/dashboard/servers", map[string]any{
		"name":        "dashsrv",
		"description": "Dashboard mutation test server",
		"transport":   "stdio",
		"command":     "npx",
		"args":        []string{"-y", "@modelcontextprotocol/server-everything", "stdio"},
	}, "")
	defer drain(registerResp)
	require.Equal(t, http.StatusCreated, registerResp.StatusCode)

	serversResp := env.do(t, http.MethodGet, "/api/dashboard/servers", nil, "")
	defer drain(serversResp)
	require.Equal(t, http.StatusOK, serversResp.StatusCode)
	var serversPayload map[string]any
	decodeJSON(t, serversResp, &serversPayload)
	servers := serversPayload["servers"].([]any)
	require.Len(t, servers, 1)
	server := servers[0].(map[string]any)
	require.Equal(t, "dashsrv", server["name"])
	require.Equal(t, true, server["enabled"])

	toolsResp := env.do(t, http.MethodGet, "/api/dashboard/tools", nil, "")
	defer drain(toolsResp)
	require.Equal(t, http.StatusOK, toolsResp.StatusCode)
	var toolsPayload map[string]any
	decodeJSON(t, toolsResp, &toolsPayload)
	require.NotEmpty(t, toolsPayload["tools"])
	firstTool := toolsPayload["tools"].([]any)[0].(map[string]any)
	require.Equal(t, true, firstTool["enabled"])

	promptsResp := env.do(t, http.MethodGet, "/api/dashboard/prompts", nil, "")
	defer drain(promptsResp)
	require.Equal(t, http.StatusOK, promptsResp.StatusCode)
	var promptsPayload map[string]any
	decodeJSON(t, promptsResp, &promptsPayload)
	require.NotEmpty(t, promptsPayload["prompts"])
	firstPrompt := promptsPayload["prompts"].([]any)[0].(map[string]any)
	require.Equal(t, true, firstPrompt["enabled"])

	proxyClient := newMCPProxyClient(t, env, "")
	toolsBefore, err := proxyClient.ListTools(context.Background(), mcp.ListToolsRequest{})
	require.NoError(t, err)
	require.Contains(t, toolResultNames(toolsBefore.Tools), "dashsrv__echo")
	promptsBefore, err := proxyClient.ListPrompts(context.Background(), mcp.ListPromptsRequest{})
	require.NoError(t, err)
	require.Contains(t, promptResultNames(promptsBefore.Prompts), "dashsrv__simple-prompt")

	disableToolResp := env.do(t, http.MethodPatch, "/api/dashboard/tools/dashsrv__echo/enabled", map[string]any{
		"enabled": false,
	}, "")
	defer drain(disableToolResp)
	require.Equal(t, http.StatusOK, disableToolResp.StatusCode)
	toolsAfterDisable, err := proxyClient.ListTools(context.Background(), mcp.ListToolsRequest{})
	require.NoError(t, err)
	require.NotContains(t, toolResultNames(toolsAfterDisable.Tools), "dashsrv__echo")

	disablePromptResp := env.do(t, http.MethodPatch, "/api/dashboard/prompts/dashsrv__simple-prompt/enabled", map[string]any{
		"enabled": false,
	}, "")
	defer drain(disablePromptResp)
	require.Equal(t, http.StatusOK, disablePromptResp.StatusCode)
	promptsAfterDisable, err := proxyClient.ListPrompts(context.Background(), mcp.ListPromptsRequest{})
	require.NoError(t, err)
	require.NotContains(t, promptResultNames(promptsAfterDisable.Prompts), "dashsrv__simple-prompt")

	disableServerResp := env.do(t, http.MethodPatch, "/api/dashboard/servers/dashsrv/enabled", map[string]any{
		"enabled": false,
	}, "")
	defer drain(disableServerResp)
	require.Equal(t, http.StatusOK, disableServerResp.StatusCode)

	toolsAfterServerDisableResp := env.do(t, http.MethodGet, "/api/dashboard/tools", nil, "")
	defer drain(toolsAfterServerDisableResp)
	require.Equal(t, http.StatusOK, toolsAfterServerDisableResp.StatusCode)
	var toolsAfterServerDisablePayload map[string]any
	decodeJSON(t, toolsAfterServerDisableResp, &toolsAfterServerDisablePayload)
	var echoTool map[string]any
	for _, item := range toolsAfterServerDisablePayload["tools"].([]any) {
		tool := item.(map[string]any)
		if tool["canonical_name"] == "dashsrv__echo" {
			echoTool = tool
			break
		}
	}
	require.NotNil(t, echoTool)
	require.Equal(t, false, echoTool["enabled"])
	require.Equal(t, false, echoTool["server_enabled"])

	promptsAfterServerDisableResp := env.do(t, http.MethodGet, "/api/dashboard/prompts", nil, "")
	defer drain(promptsAfterServerDisableResp)
	require.Equal(t, http.StatusOK, promptsAfterServerDisableResp.StatusCode)
	var promptsAfterServerDisablePayload map[string]any
	decodeJSON(t, promptsAfterServerDisableResp, &promptsAfterServerDisablePayload)
	var simplePrompt map[string]any
	for _, item := range promptsAfterServerDisablePayload["prompts"].([]any) {
		prompt := item.(map[string]any)
		if prompt["canonical_name"] == "dashsrv__simple-prompt" {
			simplePrompt = prompt
			break
		}
	}
	require.NotNil(t, simplePrompt)
	require.Equal(t, false, simplePrompt["enabled"])
	require.Equal(t, false, simplePrompt["server_enabled"])

	toolsAfterServerDisable, err := proxyClient.ListTools(context.Background(), mcp.ListToolsRequest{})
	require.NoError(t, err)
	require.NotContains(t, toolResultNames(toolsAfterServerDisable.Tools), "dashsrv__get-sum")
	promptsAfterServerDisable, err := proxyClient.ListPrompts(context.Background(), mcp.ListPromptsRequest{})
	require.NoError(t, err)
	require.NotContains(t, promptResultNames(promptsAfterServerDisable.Prompts), "dashsrv__simple-prompt")

	overviewResp := env.do(t, http.MethodGet, "/api/dashboard/overview", nil, "")
	defer drain(overviewResp)
	require.Equal(t, http.StatusOK, overviewResp.StatusCode)
	var overview map[string]any
	decodeJSON(t, overviewResp, &overview)
	require.Equal(t, float64(1), overview["server_count"])
	require.Greater(t, overview["tool_count"].(float64), float64(0))
	require.Greater(t, overview["prompt_count"].(float64), float64(0))

	enableServerResp := env.do(t, http.MethodPatch, "/api/dashboard/servers/dashsrv/enabled", map[string]any{
		"enabled": true,
	}, "")
	defer drain(enableServerResp)
	require.Equal(t, http.StatusOK, enableServerResp.StatusCode)

	enableToolResp := env.do(t, http.MethodPatch, "/api/dashboard/tools/dashsrv__echo/enabled", map[string]any{
		"enabled": true,
	}, "")
	defer drain(enableToolResp)
	require.Equal(t, http.StatusOK, enableToolResp.StatusCode)

	enablePromptResp := env.do(t, http.MethodPatch, "/api/dashboard/prompts/dashsrv__simple-prompt/enabled", map[string]any{
		"enabled": true,
	}, "")
	defer drain(enablePromptResp)
	require.Equal(t, http.StatusOK, enablePromptResp.StatusCode)

	toolsAfterEnable, err := proxyClient.ListTools(context.Background(), mcp.ListToolsRequest{})
	require.NoError(t, err)
	require.Contains(t, toolResultNames(toolsAfterEnable.Tools), "dashsrv__echo")
	promptsAfterEnable, err := proxyClient.ListPrompts(context.Background(), mcp.ListPromptsRequest{})
	require.NoError(t, err)
	require.Contains(t, promptResultNames(promptsAfterEnable.Prompts), "dashsrv__simple-prompt")

	deleteResp := env.do(t, http.MethodDelete, "/api/dashboard/servers/dashsrv", nil, "")
	defer drain(deleteResp)
	require.Equal(t, http.StatusOK, deleteResp.StatusCode)

	finalServersResp := env.do(t, http.MethodGet, "/api/dashboard/servers", nil, "")
	defer drain(finalServersResp)
	require.Equal(t, http.StatusOK, finalServersResp.StatusCode)
	var finalServers map[string]any
	decodeJSON(t, finalServersResp, &finalServers)
	require.Empty(t, finalServers["servers"])
}

func TestDashboardToolGroupsCRUDAndValidation(t *testing.T) {
	env := setupE2EServer(t, model.ModeDev)
	registerEverythingServer(t, env, "")

	listResp := env.do(t, http.MethodGet, "/api/dashboard/tool-groups", nil, "")
	defer drain(listResp)
	require.Equal(t, http.StatusOK, listResp.StatusCode)
	var emptyPayload map[string]any
	decodeJSON(t, listResp, &emptyPayload)
	require.Empty(t, emptyPayload["tool_groups"])
	require.NotNil(t, emptyPayload["empty_state"])

	invalidResp := env.do(t, http.MethodPost, "/api/dashboard/tool-groups", map[string]any{
		"name":  "empty-group",
		"tools": []string{},
	}, "")
	defer drain(invalidResp)
	require.Equal(t, http.StatusBadRequest, invalidResp.StatusCode)

	createResp := env.do(t, http.MethodPost, "/api/dashboard/tool-groups", map[string]any{
		"name":        "coding",
		"description": "Coding helpers",
		"tools":       []string{"everything__echo", "everything__get-sum"},
	}, "")
	defer drain(createResp)
	require.Equal(t, http.StatusCreated, createResp.StatusCode)

	var created map[string]any
	decodeJSON(t, createResp, &created)
	require.Equal(t, "coding", created["name"])
	require.Equal(t, float64(2), created["tool_count"])

	getResp := env.do(t, http.MethodGet, "/api/dashboard/tool-groups/coding", nil, "")
	defer drain(getResp)
	require.Equal(t, http.StatusOK, getResp.StatusCode)
	var fetched map[string]any
	decodeJSON(t, getResp, &fetched)
	require.Equal(t, "coding", fetched["name"])
	tools := fetched["tools"].([]any)
	require.Len(t, tools, 2)

	deleteResp := env.do(t, http.MethodDelete, "/api/dashboard/tool-groups/coding", nil, "")
	defer drain(deleteResp)
	require.Equal(t, http.StatusOK, deleteResp.StatusCode)

	finalListResp := env.do(t, http.MethodGet, "/api/dashboard/tool-groups", nil, "")
	defer drain(finalListResp)
	require.Equal(t, http.StatusOK, finalListResp.StatusCode)
	var finalPayload map[string]any
	decodeJSON(t, finalListResp, &finalPayload)
	require.Empty(t, finalPayload["tool_groups"])
}

func TestDashboardToolGroupsRetainHealthyToolsAfterServerDeregistration(t *testing.T) {
	env := setupE2EServer(t, model.ModeDev)
	for _, name := range []string{"healthy", "retired"} {
		upstream, err := model.NewStdioServer(name, "", "/fixture", nil, nil, "")
		require.NoError(t, err)
		require.NoError(t, env.db.Create(upstream).Error)
		require.NoError(t, env.db.Create(&model.Tool{
			Name: "echo", ServerID: upstream.ID, Enabled: true, InputSchema: datatypes.JSON(`{"type":"object"}`),
		}).Error)
	}
	require.NoError(t, env.db.Create(&model.ToolGroup{
		Name: "mixed", IncludedServers: datatypes.JSON(`["healthy","retired"]`),
	}).Error)
	deleted := env.do(t, http.MethodDelete, "/api/v0/servers/retired", nil, "")
	defer drain(deleted)
	require.Equal(t, http.StatusNoContent, deleted.StatusCode)

	type groupSummary struct {
		Name      string `json:"name"`
		ToolCount int    `json:"tool_count"`
		Tools     []struct {
			CanonicalName string `json:"canonical_name"`
		} `json:"tools"`
	}
	checkGroup := func(t *testing.T, group groupSummary) {
		t.Helper()
		require.Equal(t, "mixed", group.Name)
		require.Equal(t, 1, group.ToolCount)
		require.Len(t, group.Tools, 1)
		require.Equal(t, "healthy__echo", group.Tools[0].CanonicalName)
	}
	const path = "/api/dashboard/tool-groups"
	t.Run("list", func(t *testing.T) {
		resp := env.do(t, http.MethodGet, path, nil, "")
		defer drain(resp)
		require.Equal(t, http.StatusOK, resp.StatusCode)
		var list struct {
			ToolGroups []groupSummary `json:"tool_groups"`
		}
		decodeJSON(t, resp, &list)
		require.Len(t, list.ToolGroups, 1)
		checkGroup(t, list.ToolGroups[0])
	})
	t.Run("detail", func(t *testing.T) {
		resp := env.do(t, http.MethodGet, path+"/mixed", nil, "")
		defer drain(resp)
		require.Equal(t, http.StatusOK, resp.StatusCode)
		var group groupSummary
		decodeJSON(t, resp, &group)
		checkGroup(t, group)
	})
}

func TestDashboardRegisterServerHandlesOAuth(t *testing.T) {
	env := setupE2EServer(t, model.ModeDev)
	upstream := newMockOAuthMCPServer(t)

	registerResp := env.do(t, http.MethodPost, "/api/dashboard/servers", map[string]any{
		"name":        "oauthdash",
		"description": "Dashboard OAuth server",
		"transport":   "streamable_http",
		"url":         upstream.server.URL + "/mcp",
	}, "")
	defer drain(registerResp)
	require.Equal(t, http.StatusAccepted, registerResp.StatusCode)

	var registerPayload struct {
		AuthorizationRequired *types.UpstreamOAuthAuthorizationRequired `json:"authorization_required"`
	}
	decodeJSON(t, registerResp, &registerPayload)
	require.NotNil(t, registerPayload.AuthorizationRequired)

	sessionResp := env.do(
		t,
		http.MethodGet,
		"/api/dashboard/oauth/session/"+registerPayload.AuthorizationRequired.SessionID,
		nil,
		"",
	)
	defer drain(sessionResp)
	require.Equal(t, http.StatusOK, sessionResp.StatusCode)

	var pendingPayload map[string]any
	decodeJSON(t, sessionResp, &pendingPayload)
	require.Equal(t, "pending", pendingPayload["status"])

	authClient := &http.Client{
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	authResp, err := authClient.Get(registerPayload.AuthorizationRequired.AuthorizationURL)
	require.NoError(t, err)
	defer authResp.Body.Close()
	require.Equal(t, http.StatusFound, authResp.StatusCode)

	callbackURL, err := url.Parse(authResp.Header.Get("Location"))
	require.NoError(t, err)

	callbackResp, err := http.Get(callbackURL.String())
	require.NoError(t, err)
	defer callbackResp.Body.Close()
	require.Equal(t, http.StatusOK, callbackResp.StatusCode)
	require.Contains(t, readBody(t, callbackResp), "Authorization successful")

	completedResp := env.do(
		t,
		http.MethodGet,
		"/api/dashboard/oauth/session/"+registerPayload.AuthorizationRequired.SessionID,
		nil,
		"",
	)
	defer drain(completedResp)
	require.Equal(t, http.StatusOK, completedResp.StatusCode)

	var completedPayload map[string]any
	decodeJSON(t, completedResp, &completedPayload)
	require.Equal(t, "completed", completedPayload["status"])

	serversResp := env.do(t, http.MethodGet, "/api/dashboard/servers", nil, "")
	defer drain(serversResp)
	require.Equal(t, http.StatusOK, serversResp.StatusCode)
	require.Contains(t, readBody(t, serversResp), "oauthdash")

	proxyClient := newMCPProxyClient(t, env, "")
	tools, err := proxyClient.ListTools(context.Background(), mcp.ListToolsRequest{})
	require.NoError(t, err)
	require.Contains(t, toolResultNames(tools.Tools), "oauthdash__echo")
}

func TestDashboardOAuthCallbackMissingParams(t *testing.T) {
	env := setupE2EServer(t, model.ModeDev)

	resp := env.do(t, http.MethodGet, "/api/dashboard/oauth/callback", nil, "")
	defer drain(resp)
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	require.Contains(t, readBody(t, resp), "Missing required OAuth callback parameters")
}

func TestDashboardOAuthCallbackFailureIsTracked(t *testing.T) {
	env := setupE2EServer(t, model.ModeDev)
	upstream := newMockOAuthMCPServer(t)

	registerResp := env.do(t, http.MethodPost, "/api/dashboard/servers", map[string]any{
		"name":      "oauthfail",
		"transport": "streamable_http",
		"url":       upstream.server.URL + "/mcp",
	}, "")
	defer drain(registerResp)
	require.Equal(t, http.StatusAccepted, registerResp.StatusCode)

	var registerPayload struct {
		AuthorizationRequired *types.UpstreamOAuthAuthorizationRequired `json:"authorization_required"`
	}
	decodeJSON(t, registerResp, &registerPayload)
	require.NotNil(t, registerPayload.AuthorizationRequired)

	authURL, err := url.Parse(registerPayload.AuthorizationRequired.AuthorizationURL)
	require.NoError(t, err)
	state := authURL.Query().Get("state")
	require.NotEmpty(t, state)

	callbackResp := env.do(
		t,
		http.MethodGet,
		"/api/dashboard/oauth/callback?error=access_denied&state="+url.QueryEscape(state),
		nil,
		"",
	)
	defer drain(callbackResp)
	require.Equal(t, http.StatusBadRequest, callbackResp.StatusCode)
	require.Contains(t, readBody(t, callbackResp), "Authorization failed")

	sessionResp := env.do(
		t,
		http.MethodGet,
		"/api/dashboard/oauth/session/"+registerPayload.AuthorizationRequired.SessionID,
		nil,
		"",
	)
	defer drain(sessionResp)
	require.Equal(t, http.StatusOK, sessionResp.StatusCode)

	var sessionPayload map[string]any
	decodeJSON(t, sessionResp, &sessionPayload)
	require.Equal(t, "failed", sessionPayload["status"])
}

func TestDashboardOAuthSessionExpiresAndCleansUp(t *testing.T) {
	env := setupE2EServer(t, model.ModeDev)
	upstream := newMockOAuthMCPServer(t)

	registerResp := env.do(t, http.MethodPost, "/api/dashboard/servers", map[string]any{
		"name":      "oauthexpire",
		"transport": "streamable_http",
		"url":       upstream.server.URL + "/mcp",
	}, "")
	defer drain(registerResp)
	require.Equal(t, http.StatusAccepted, registerResp.StatusCode)

	var registerPayload struct {
		AuthorizationRequired *types.UpstreamOAuthAuthorizationRequired `json:"authorization_required"`
	}
	decodeJSON(t, registerResp, &registerPayload)
	require.NotNil(t, registerPayload.AuthorizationRequired)

	require.NoError(t, env.db.Model(&model.UpstreamOAuthPendingSession{}).
		Where("session_id = ?", registerPayload.AuthorizationRequired.SessionID).
		Update("expires_at", time.Now().Add(-time.Minute)).Error)

	sessionResp := env.do(
		t,
		http.MethodGet,
		"/api/dashboard/oauth/session/"+registerPayload.AuthorizationRequired.SessionID,
		nil,
		"",
	)
	defer drain(sessionResp)
	require.Equal(t, http.StatusOK, sessionResp.StatusCode)

	var sessionPayload map[string]any
	decodeJSON(t, sessionResp, &sessionPayload)
	require.Equal(t, "expired", sessionPayload["status"])

	var pendingCount int64
	require.NoError(t, env.db.Unscoped().Model(&model.UpstreamOAuthPendingSession{}).
		Where("session_id = ?", registerPayload.AuthorizationRequired.SessionID).
		Count(&pendingCount).Error)
	require.Zero(t, pendingCount)
}

func toolResultNames(tools []mcp.Tool) []string {
	names := make([]string, 0, len(tools))
	for _, tool := range tools {
		names = append(names, tool.Name)
	}
	return names
}

func promptResultNames(prompts []mcp.Prompt) []string {
	names := make([]string, 0, len(prompts))
	for _, prompt := range prompts {
		names = append(names, prompt.Name)
	}
	return names
}

func readBody(t *testing.T, resp *http.Response) string {
	t.Helper()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return string(body)
}

func TestDashboardEnterpriseOAuthReturnNeedsAuthenticatedCompletion(t *testing.T) {
	env := setupE2EServer(t, model.ModeEnterprise)
	upstream := newMockOAuthMCPServer(t)
	register := env.do(t, http.MethodPost, "/api/v0/dashboard/servers", map[string]any{
		"name": "enterprise", "transport": "streamable_http", "url": upstream.server.URL + "/mcp",
		"oauth_redirect_uri": "https://other.example/callback",
	}, env.adminToken)
	defer drain(register)
	require.Equal(t, http.StatusAccepted, register.StatusCode)
	var result types.RegisterServerResult
	decodeJSON(t, register, &result)
	auth := result.AuthorizationRequired
	require.NotNil(t, auth)
	require.NotContains(t, auth.AuthorizationURL, env.adminToken)
	provider, err := url.Parse(auth.AuthorizationURL)
	require.NoError(t, err)
	require.Equal(t, env.baseURL+"/dashboard/oauth/return", provider.Query().Get("redirect_uri"))

	// The provider navigation can load the return page, but cannot authorize a server.
	landing, err := http.Get(auth.AuthorizationURL)
	require.NoError(t, err)
	defer drain(landing)
	require.Equal(t, http.StatusOK, landing.StatusCode)
	require.Equal(t, "no-referrer", landing.Header.Get("Referrer-Policy"))
	require.Contains(t, readBody(t, landing), "MCPJungle Dashboard")
	params := landing.Request.URL.Query()
	body := map[string]string{"code": params.Get("code"), "state": params.Get("state")}
	path := "/api/v0/upstream_oauth/sessions/" + auth.SessionID + "/complete"
	unauthorized := env.do(t, http.MethodPost, path, body, "")
	drain(unauthorized)
	require.Equal(t, http.StatusUnauthorized, unauthorized.StatusCode)
	checkStatus := func(want string) {
		t.Helper()
		resp := env.do(t, http.MethodGet, "/api/dashboard/oauth/session/"+auth.SessionID, nil, env.adminToken)
		defer drain(resp)
		require.Equal(t, http.StatusOK, resp.StatusCode)
		var session struct{ Status string }
		decodeJSON(t, resp, &session)
		require.Equal(t, want, session.Status)
	}
	checkStatus("pending")
	response := env.do(t, http.MethodPost, path, body, env.adminToken)
	drain(response)
	require.Equal(t, http.StatusCreated, response.StatusCode)
	checkStatus("completed")
}

func TestDashboardEnterpriseGroupUsesServerAllowList(t *testing.T) {
	env := setupE2EServer(t, model.ModeEnterprise)
	upstream := newMockPublicMCPServer(t)
	register := env.do(t, http.MethodPost, "/api/dashboard/servers", map[string]any{
		"name": "pilot-server", "transport": "streamable_http", "url": upstream.server.URL + "/mcp",
	}, env.adminToken)
	drain(register)
	require.Equal(t, http.StatusCreated, register.StatusCode)
	const tool = "pilot-server__echo"
	group := env.do(t, http.MethodPost, "/api/v0/dashboard/tool-groups", map[string]any{
		"name": "pilot-group", "tools": []string{tool},
	}, env.adminToken)
	drain(group)
	require.Equal(t, http.StatusCreated, group.StatusCode)
	denied := env.do(t, http.MethodGet, "/v0/groups/pilot-group/mcp", nil, env.adminToken)
	drain(denied)
	require.Equal(t, http.StatusUnauthorized, denied.StatusCode)

	for _, tc := range []struct {
		name, allow string
		allowed     bool
	}{
		{"wildcard", "*", true}, {"server", "pilot-server", true}, {"group-only", "pilot-group", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			token := createMcpClient(t, env, tc.name, []string{tc.allow})
			client := newGroupMCPClient(t, env, "pilot-group", token)
			defer client.Close()
			tools, err := client.ListTools(t.Context(), mcp.ListToolsRequest{})
			require.NoError(t, err)
			if tc.allowed {
				require.Equal(t, []string{tool}, toolResultNames(tools.Tools))
			} else {
				require.Empty(t, tools.Tools)
			}
			result, err := client.CallTool(t.Context(), mcp.CallToolRequest{
				Params: mcp.CallToolParams{Name: tool, Arguments: map[string]any{"msg": "pilot"}},
			})
			if !tc.allowed {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.False(t, result.IsError)
			require.Contains(t, result.Content, mcp.TextContent{Type: "text", Text: "public echo: pilot"})
		})
	}
}
