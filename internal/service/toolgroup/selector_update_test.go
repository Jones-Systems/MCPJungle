package toolgroup

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/pkg/apierrors"
	"github.com/mcpjungle/mcpjungle/pkg/testhelpers"
	"github.com/stretchr/testify/require"
	"gorm.io/datatypes"
	"gorm.io/gorm"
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

func TestToolGroupUpdateClearsDeregisteredServerSelector(t *testing.T) {
	db := testhelpers.SetupTestDB(t).DB
	upstream, err := model.NewStdioServer("retired", "", "fixture", nil, nil, "")
	require.NoError(t, err)
	require.NoError(t, db.Create(upstream).Error)
	require.NoError(t, db.Create(&model.Tool{
		Name: "call", ServerID: upstream.ID, Enabled: true, InputSchema: datatypes.JSON(`{"type":"object"}`),
	}).Error)
	mcp := newTestMCPService(t, db)
	t.Cleanup(mcp.Shutdown)
	service, err := NewToolGroupService(db, mcp)
	require.NoError(t, err)
	const name = "editable"
	require.NoError(t, service.CreateToolGroup(&model.ToolGroup{
		Name: name, IncludedServers: datatypes.JSON(`["retired"]`),
	}))
	require.NoError(t, mcp.DeregisterMcpServer(upstream.Name))
	_, err = service.UpdateToolGroup(name, &model.ToolGroup{Description: "cleared"})
	require.NoError(t, err)
	stored, err := service.GetToolGroup(name)
	require.NoError(t, err)
	servers, err := stored.GetServers()
	require.NoError(t, err)
	require.Empty(t, servers)
	require.Equal(t, "cleared", stored.Description)
	proxy, ok := service.GetToolGroupMCPServer(name)
	require.True(t, ok)
	require.Empty(t, proxy.ListTools())
}

func TestToolGroupUpdateAllowsOnlyPreviouslyStoredMissingServers(t *testing.T) {
	db := testhelpers.SetupTestDB(t).DB
	for _, name := range []string{"retired-first", "retired-second"} {
		upstream, err := model.NewStdioServer(name, "", "fixture", nil, nil, "")
		require.NoError(t, err)
		require.NoError(t, db.Create(upstream).Error)
		require.NoError(t, db.Create(&model.Tool{
			Name: "call", ServerID: upstream.ID, Enabled: true, InputSchema: datatypes.JSON(`{"type":"object"}`),
		}).Error)
	}
	mcp := newTestMCPService(t, db)
	t.Cleanup(mcp.Shutdown)
	service, err := NewToolGroupService(db, mcp)
	require.NoError(t, err)
	const name = "partially-cleared"
	require.NoError(t, service.CreateToolGroup(&model.ToolGroup{
		Name: name, IncludedServers: datatypes.JSON(`["retired-first","retired-second"]`),
	}))
	require.NoError(t, mcp.DeregisterMcpServer("retired-first"))
	require.NoError(t, mcp.DeregisterMcpServer("retired-second"))

	_, err = service.UpdateToolGroup(name, &model.ToolGroup{
		IncludedServers: datatypes.JSON(`["retired-second"]`),
	})
	require.NoError(t, err)
	_, err = service.UpdateToolGroup(name, &model.ToolGroup{
		IncludedServers: datatypes.JSON(`["retired-second","never-registered"]`),
	})
	require.ErrorIs(t, err, apierrors.ErrNotFound)
	require.ErrorContains(t, err, "never-registered")

	stored, err := service.GetToolGroup(name)
	require.NoError(t, err)
	servers, err := stored.GetServers()
	require.NoError(t, err)
	require.Equal(t, []string{"retired-second"}, servers)
	proxy, ok := service.GetToolGroupMCPServer(name)
	require.True(t, ok)
	require.Empty(t, proxy.ListTools())
}

func TestToolGroupUpdateRetainingMissingServerPreservesHealthyTools(t *testing.T) {
	db := testhelpers.SetupTestDB(t).DB
	var upstreams []*model.McpServer
	for _, name := range []string{"retired-first", "retired-second", "healthy"} {
		upstream, err := model.NewStdioServer(name, "", "fixture", nil, nil, "")
		require.NoError(t, err)
		upstreams = append(upstreams, upstream)
	}
	sse, err := model.NewSSEServer("healthy-sse", "", "http://example.test/sse", "", "")
	require.NoError(t, err)
	for _, upstream := range append(upstreams, sse) {
		require.NoError(t, db.Create(upstream).Error)
		require.NoError(t, db.Create(&model.Tool{
			Name: "call", ServerID: upstream.ID, Enabled: true, InputSchema: datatypes.JSON(`{"type":"object"}`),
		}).Error)
	}
	mcp := newTestMCPService(t, db)
	t.Cleanup(mcp.Shutdown)
	service, err := NewToolGroupService(db, mcp)
	require.NoError(t, err)
	const name = "partially-edited"
	require.NoError(t, service.CreateToolGroup(&model.ToolGroup{
		Name: name, IncludedServers: datatypes.JSON(`["retired-first","retired-second","healthy","healthy-sse"]`),
	}))
	require.NoError(t, mcp.DeregisterMcpServer("retired-first"))
	require.NoError(t, mcp.DeregisterMcpServer("retired-second"))
	_, err = service.UpdateToolGroup(name, &model.ToolGroup{
		IncludedServers: datatypes.JSON(`["retired-second","healthy","healthy-sse"]`),
	})
	require.NoError(t, err)

	t.Run("effective tools", func(t *testing.T) {
		tools, err := service.ResolveEffectiveTools(name)
		require.NoError(t, err)
		require.Equal(t, []string{"healthy-sse__call", "healthy__call"}, tools)
	})
	t.Run("restart", func(t *testing.T) {
		restarted, err := NewToolGroupService(db, mcp)
		require.NoError(t, err)
		streamable, sse, ok := restarted.GetToolGroupMCPServers(name)
		require.True(t, ok)
		require.Len(t, streamable.ListTools(), 1)
		require.NotNil(t, streamable.GetTool("healthy__call"))
		require.Len(t, sse.ListTools(), 1)
		require.NotNil(t, sse.GetTool("healthy-sse__call"))
	})
}

func TestDelayedToolAdditionRespectsRecreatedGroup(t *testing.T) {
	db := setupInMemoryDB(t)
	upstream, err := model.NewStdioServer("fixture", "", "fixture", nil, nil, "")
	require.NoError(t, err)
	require.NoError(t, db.Create(upstream).Error)
	for _, name := range []string{"existing", "new"} {
		require.NoError(t, db.Create(&model.Tool{
			Name: name, ServerID: upstream.ID, Enabled: true, InputSchema: datatypes.JSON(`{"type":"object"}`),
		}).Error)
	}
	mcp := newTestMCPService(t, db)
	t.Cleanup(mcp.Shutdown)
	service, err := NewToolGroupService(db, mcp)
	require.NoError(t, err)
	const name = "recreated"
	require.NoError(t, service.CreateToolGroup(&model.ToolGroup{
		Name: name, IncludedServers: datatypes.JSON(`["fixture"]`),
	}))

	read, resume := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(resume) })
	defer unblock()
	var paused atomic.Bool
	const callback = "fixture:pause_tool_group_lookup"
	require.NoError(t, db.Callback().Query().After("gorm:query").Register(callback, func(tx *gorm.DB) {
		if tx.Statement.Schema != nil && tx.Statement.Schema.Name == "ToolGroup" && paused.CompareAndSwap(false, true) {
			close(read)
			<-resume
		}
	}))
	t.Cleanup(func() { _ = db.Callback().Query().Remove(callback) })
	added := make(chan error, 1)
	go func() { added <- service.handleToolAddition("fixture__new") }()
	select {
	case <-read:
	case <-time.After(5 * time.Second):
		t.Fatal("tool-add callback did not read group selectors")
	}
	recreate := func() {
		require.NoError(t, service.DeleteToolGroup(name))
		require.NoError(t, service.CreateToolGroup(&model.ToolGroup{
			Name: name, IncludedServers: datatypes.JSON(`["fixture"]`), ExcludedTools: datatypes.JSON(`["fixture__new"]`),
		}))
	}
	// Recreate in the gap if the callback does not hold the group lock.
	if service.groupsMu.TryLock() {
		service.groupsMu.Unlock()
		recreate()
		unblock()
		require.NoError(t, <-added)
	} else {
		unblock()
		require.NoError(t, <-added)
		recreate()
	}
	proxy, ok := service.GetToolGroupMCPServer(name)
	require.True(t, ok)
	require.NotNil(t, proxy.GetTool("fixture__existing"))
	require.Nil(t, proxy.GetTool("fixture__new"))
}
