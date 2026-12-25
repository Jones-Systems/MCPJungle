package toolgroup

import (
	"testing"

	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/stretchr/testify/require"
	"gorm.io/datatypes"
)

func TestToolGroupPersistsSelectorsWithoutCatalogChanges(t *testing.T) {
	db := setupInMemoryDB(t)
	active, err := model.NewStdioServer("active", "", "fixture", nil, nil, "")
	require.NoError(t, err)
	require.NoError(t, db.Create(active).Error)
	disabled, err := model.NewStdioServer("disabled", "", "fixture", nil, nil, "")
	require.NoError(t, err)
	disabled.Enabled = false
	require.NoError(t, db.Create(disabled).Error)
	require.NoError(t, db.Create(&model.Tool{
		Name: "call", ServerID: active.ID, Enabled: true, InputSchema: datatypes.JSON(`{"type":"object"}`),
	}).Error)
	mcp := newTestMCPService(t, db)
	t.Cleanup(mcp.Shutdown)
	service, err := NewToolGroupService(db, mcp)
	require.NoError(t, err)

	const name = "selectors"
	require.NoError(t, service.CreateToolGroup(&model.ToolGroup{
		Name: name, Description: "description", IncludedTools: datatypes.JSON(`["active__call"]`),
	}))
	proxy, found := service.GetToolGroupMCPServer(name)
	require.True(t, found)
	_, err = service.UpdateToolGroup(name, &model.ToolGroup{
		Description:     "description",
		IncludedServers: datatypes.JSON(`["active","disabled"]`),
		ExcludedTools:   datatypes.JSON(`["disabled__future"]`),
	})
	require.NoError(t, err)
	stored, err := service.GetToolGroup(name)
	require.NoError(t, err)
	tools, err := stored.GetTools()
	require.NoError(t, err)
	require.Empty(t, tools)
	servers, err := stored.GetServers()
	require.NoError(t, err)
	require.Equal(t, []string{"active", "disabled"}, servers)
	excluded, err := stored.GetExcludedTools()
	require.NoError(t, err)
	require.Equal(t, []string{"disabled__future"}, excluded)
	require.NotNil(t, proxy.GetTool("active__call"))

	_, err = service.UpdateToolGroup(name, &model.ToolGroup{IncludedTools: datatypes.JSON(`["active__call"]`)})
	require.NoError(t, err)
	stored, err = service.GetToolGroup(name)
	require.NoError(t, err)
	require.Empty(t, stored.Description)
	servers, err = stored.GetServers()
	require.NoError(t, err)
	require.Empty(t, servers)
	excluded, err = stored.GetExcludedTools()
	require.NoError(t, err)
	require.Empty(t, excluded)
	require.NotNil(t, proxy.GetTool("active__call"))
}
