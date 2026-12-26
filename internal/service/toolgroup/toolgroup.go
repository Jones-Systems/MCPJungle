// Package toolgroup provides functionality to manage tool groups and their associated MCP proxy servers.
package toolgroup

import (
	"bytes"
	"errors"
	"fmt"
	"log"
	"regexp"
	"slices"
	"sort"
	"sync"

	mcpgo "github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/internal/service/mcp"
	"github.com/mcpjungle/mcpjungle/pkg/apierrors"
	"github.com/mcpjungle/mcpjungle/pkg/types"
	"github.com/mcpjungle/mcpjungle/pkg/util"
	"github.com/mcpjungle/mcpjungle/pkg/version"
	"gorm.io/gorm"
)

var ErrToolGroupNotFound = fmt.Errorf("tool group not found: %w", apierrors.ErrNotFound)

// ValidGroupName is a regex that matches valid tool group names.
// A valid tool group name must start with an alphanumeric character and can contain
// alphanumeric characters, underscores, and hyphens.
// This ensures that the group name can be safely used in URLs.
var ValidGroupName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]*$`)

type groupMCPServers struct {
	streamable *server.MCPServer
	sse        *server.MCPServer
}

// An existing group can keep selectors for upstreams that have been removed.
// Resolve the rest so edits can preserve disabled tools while clearing stale selectors.
type existingGroupToolResolver struct {
	model.ToolResolver
	allowMissing func(string) bool // nil permits all selectors when resolving a stored group
}

func (r existingGroupToolResolver) ListToolsByServer(name string) ([]model.Tool, error) {
	tools, err := r.ToolResolver.ListToolsByServer(name)
	if errors.Is(err, apierrors.ErrNotFound) && (r.allowMissing == nil || r.allowMissing(name)) {
		return nil, nil
	}
	return tools, err
}

// ToolGroupService provides methods to manage tool groups and their associated MCP proxy servers.
type ToolGroupService struct {
	db *gorm.DB

	mcpService *mcp.MCPService

	// Publish and remove both proxies together with the corresponding DB write.
	groupsMu       sync.RWMutex
	groups         map[string]groupMCPServers
	onGroupDeleted func(*server.MCPServer)
}

func NewToolGroupService(db *gorm.DB, mcpService *mcp.MCPService) (*ToolGroupService, error) {
	s := &ToolGroupService{
		db:         db,
		mcpService: mcpService,
		groups:     make(map[string]groupMCPServers),
	}

	// register callbacks with mcp service to be notified when a tool gets added/removed
	mcpService.SetToolDeletionCallback(s.handleToolDeletion)
	mcpService.SetToolAdditionCallback(s.handleToolAddition)

	if err := s.initToolGroupMCPServers(); err != nil {
		return nil, fmt.Errorf("failed to initialize tool group MCP servers: %w", err)
	}
	return s, nil
}

// CreateToolGroup creates a new tool group in the database and a Proxy MCP server that just exposes the specified tools.
func (s *ToolGroupService) CreateToolGroup(group *model.ToolGroup) error {
	// validate the tool group name
	if len(group.Name) == 0 {
		return fmt.Errorf("tool group name cannot be empty: %w", apierrors.ErrInvalidInput)
	}
	if !ValidGroupName.MatchString(group.Name) {
		return fmt.Errorf(
			"invalid group name: name must start with an alphanumeric character and "+
				"can only contain alphanumeric characters, underscores, and hyphens: %w",
			apierrors.ErrInvalidInput,
		)
	}

	// resolve all effective tools for this group
	toolNames, err := group.ResolveEffectiveTools(s.mcpService)
	if err != nil {
		return fmt.Errorf("failed to resolve effective tools: %w", err)
	}
	if len(toolNames) == 0 {
		return fmt.Errorf(
			"tool group must contain at least one tool after resolving servers and exclusions: %w",
			apierrors.ErrInvalidInput,
		)
	}

	// create the proxy MCP servers that expose only specified tools
	mcpServer := s.newMCPServer(group.Name)
	sseMcpServer := s.newSseMCPServer(group.Name)

	// populate the MCP servers with the specified tools
	// this also has a side effect of validating that the tools exist in mcpjungle.
	// if a tool does not exist, return an error without creating the group.
	for _, name := range toolNames {
		tool, exists := s.mcpService.GetToolInstance(name)
		if !exists {
			return fmt.Errorf("tool %s does not exist or is disabled: %w", name, apierrors.ErrInvalidInput)
		}

		parentServer, err := s.mcpService.GetToolParentServer(name)
		if err != nil {
			return fmt.Errorf("failed to get parent MCP server of the tool %s: %w", name, err)
		}

		if parentServer.Transport == types.TransportSSE {
			sseMcpServer.AddTool(tool, s.mcpService.MCPProxyToolCallHandler)
		} else {
			mcpServer.AddTool(tool, s.mcpService.MCPProxyToolCallHandler)
		}
	}

	// first, add the tool group to the database
	// this also checks for uniqueness of the group's name
	s.groupsMu.Lock()
	defer s.groupsMu.Unlock()
	if err := s.db.Create(group).Error; err != nil {
		return fmt.Errorf("failed to create tool group: %w", err)
	}

	// finally, add the proxy MCPs to the tool group MCPs manager so that it is ready to serve
	s.groups[group.Name] = groupMCPServers{streamable: mcpServer, sse: sseMcpServer}

	return nil
}

// UpdateToolGroup updates an existing tool group without causing any downtime for its MCP proxy servers.
// It returns the configuration of the original tool group before the update.
// If the tool group does not exist, it returns ErrToolGroupNotFound.
func (s *ToolGroupService) UpdateToolGroup(name string, updatedGroup *model.ToolGroup) (*model.ToolGroup, error) {
	s.groupsMu.Lock()
	defer s.groupsMu.Unlock()

	oldGroup, err := s.GetToolGroup(name)
	if err != nil {
		if errors.Is(err, ErrToolGroupNotFound) {
			return nil, err
		}
		return nil, fmt.Errorf("failed to retrieve the tool group: %w", err)
	}

	oldServers, err := oldGroup.GetServers()
	if err != nil {
		return nil, fmt.Errorf("failed to get included servers of original group: %w", err)
	}
	resolver := existingGroupToolResolver{
		ToolResolver: s.mcpService,
		allowMissing: func(serverName string) bool { return slices.Contains(oldServers, serverName) },
	}
	updatedToolNames, err := updatedGroup.ResolveEffectiveTools(resolver)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve effective tools of the updated group: %w", err)
	}

	proxies, exists := s.groups[name]
	if !exists {
		return nil, fmt.Errorf("MCP server for tool group %s does not exist", name)
	}
	streamableTools, sseTools := proxies.streamable.ListTools(), proxies.sse.ListTools()
	liveTools := make([]string, 0, len(streamableTools)+len(sseTools))
	for toolName := range streamableTools {
		liveTools = append(liveTools, toolName)
	}
	for toolName := range sseTools {
		liveTools = append(liveTools, toolName)
	}
	toolsAdded, toolsRemoved := util.DiffTools(liveTools, updatedToolNames)

	configChanged := updatedGroup.Description != oldGroup.Description ||
		!bytes.Equal(updatedGroup.IncludedTools, oldGroup.IncludedTools) ||
		!bytes.Equal(updatedGroup.IncludedServers, oldGroup.IncludedServers) ||
		!bytes.Equal(updatedGroup.ExcludedTools, oldGroup.ExcludedTools)
	if !configChanged && len(toolsAdded) == 0 && len(toolsRemoved) == 0 {
		return oldGroup, nil
	}

	oldToolNames, err := oldGroup.ResolveEffectiveTools(resolver)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve effective tools of original group: %w", err)
	}

	var sseToolsToAdd, normalToolsToAdd []mcpgo.Tool
	for _, toolName := range toolsAdded {
		tool, exists := s.mcpService.GetToolInstance(toolName)
		if !exists {
			if slices.Contains(oldToolNames, toolName) {
				// A retained selector may refer to a tool that is currently disabled.
				continue
			}
			return nil, fmt.Errorf("tool %s does not exist or is disabled: %w", toolName, apierrors.ErrInvalidInput)
		}

		parentServer, err := s.mcpService.GetToolParentServer(toolName)
		if err != nil {
			return nil, fmt.Errorf("failed to get parent MCP server of the tool %s: %w", toolName, err)
		}

		if parentServer.Transport == types.TransportSSE {
			sseToolsToAdd = append(sseToolsToAdd, tool)
		} else {
			normalToolsToAdd = append(normalToolsToAdd, tool)
		}
	}
	if !configChanged && len(normalToolsToAdd) == 0 && len(sseToolsToAdd) == 0 && len(toolsRemoved) == 0 {
		return oldGroup, nil
	}

	// Persist selector edits even if they leave today's catalog unchanged.
	// The explicit columns also persist empty descriptions and selectors.
	updatedGroup.Name = name
	if err := s.db.Model(&model.ToolGroup{}).Where("id = ?", oldGroup.ID).Updates(map[string]any{
		"description":      updatedGroup.Description,
		"included_tools":   updatedGroup.IncludedTools,
		"included_servers": updatedGroup.IncludedServers,
		"excluded_tools":   updatedGroup.ExcludedTools,
	}).Error; err != nil {
		return nil, fmt.Errorf("failed to update tool group in DB: %w", err)
	}

	if len(toolsRemoved) > 0 {
		proxies.streamable.DeleteTools(toolsRemoved...)
		proxies.sse.DeleteTools(toolsRemoved...)
	}

	for _, tool := range normalToolsToAdd {
		proxies.streamable.AddTool(tool, s.mcpService.MCPProxyToolCallHandler)
	}
	for _, tool := range sseToolsToAdd {
		proxies.sse.AddTool(tool, s.mcpService.MCPProxyToolCallHandler)
	}

	return oldGroup, nil
}

// ResolveEffectiveTools resolves all effective tools for the specified tool group.
// The resulting list is sorted for deterministic API responses and tests.
func (s *ToolGroupService) ResolveEffectiveTools(name string) ([]string, error) {
	group, err := s.GetToolGroup(name)
	if err != nil {
		return nil, err
	}
	return s.ResolveStoredGroupEffectiveTools(group)
}

// ResolveStoredGroupEffectiveTools resolves an already-loaded group and skips
// selectors for servers that are no longer registered.
func (s *ToolGroupService) ResolveStoredGroupEffectiveTools(group *model.ToolGroup) ([]string, error) {
	tools, err := group.ResolveEffectiveTools(existingGroupToolResolver{ToolResolver: s.mcpService})
	if err != nil {
		return nil, fmt.Errorf("failed to resolve effective tools for group %s: %w", group.Name, err)
	}

	sort.Strings(tools)
	return tools, nil
}

// GetToolGroup retrieves a tool group by name from the database.
func (s *ToolGroupService) GetToolGroup(name string) (*model.ToolGroup, error) {
	var group model.ToolGroup
	if err := s.db.Where("name = ?", name).First(&group).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrToolGroupNotFound
		}
		return nil, err
	}
	return &group, nil
}

// ListToolGroups retrieves all tool groups from the database.
func (s *ToolGroupService) ListToolGroups() ([]model.ToolGroup, error) {
	var groups []model.ToolGroup
	if err := s.db.Find(&groups).Error; err != nil {
		return nil, err
	}
	return groups, nil
}

func (s *ToolGroupService) DeleteToolGroup(name string) error {
	s.groupsMu.Lock()
	if err := s.db.Unscoped().Where("name = ?", name).Delete(&model.ToolGroup{}).Error; err != nil {
		s.groupsMu.Unlock()
		return fmt.Errorf("failed to delete toolgroup: %w", err)
	}
	proxies, exists := s.groups[name]
	delete(s.groups, name)
	deleted := s.onGroupDeleted
	s.groupsMu.Unlock()
	if exists && deleted != nil {
		deleted(proxies.streamable)
	}
	return nil
}

// SetToolGroupDeletionCallback receives the proxy identity of a deleted group.
func (s *ToolGroupService) SetToolGroupDeletionCallback(fn func(*server.MCPServer)) {
	s.groupsMu.Lock()
	defer s.groupsMu.Unlock()
	s.onGroupDeleted = fn
}

// GetToolGroupMCPServers returns both proxies for the same live group.
func (s *ToolGroupService) GetToolGroupMCPServers(name string) (streamable, sse *server.MCPServer, exists bool) {
	s.groupsMu.RLock()
	defer s.groupsMu.RUnlock()
	proxies, exists := s.groups[name]
	return proxies.streamable, proxies.sse, exists
}

// GetToolGroupMCPServer retrieves the MCP proxy server for a given tool group name.
func (s *ToolGroupService) GetToolGroupMCPServer(name string) (*server.MCPServer, bool) {
	streamable, _, exists := s.GetToolGroupMCPServers(name)
	return streamable, exists
}

// GetToolGroupSseMCPServer retrieves the SSE MCP proxy server for a given tool group name.
func (s *ToolGroupService) GetToolGroupSseMCPServer(name string) (*server.MCPServer, bool) {
	_, sse, exists := s.GetToolGroupMCPServers(name)
	return sse, exists
}

// newMCPServer creates a new MCP proxy server for a given tool group name.
// The advertised version is tied to the mcpjungle server version (pkg/version)
// so each tool-group proxy reports the host's version instead of a hardcoded
// string.
func (s *ToolGroupService) newMCPServer(groupName string) *server.MCPServer {
	return server.NewMCPServer(
		fmt.Sprintf("MCPJungle proxy MCP server for tool group: %s", groupName),
		version.GetVersion(),
		server.WithResourceCapabilities(false, false),
		server.WithToolCapabilities(true),
		server.WithPromptCapabilities(true),
		server.WithToolFilter(mcp.ProxyToolFilter),
	)
}

// newSseMCPServer creates a new SSE MCP proxy server for a given tool group name.
func (s *ToolGroupService) newSseMCPServer(groupName string) *server.MCPServer {
	return server.NewMCPServer(
		fmt.Sprintf("MCPJungle proxy MCP server for SSE transport for tool group: %s", groupName),
		version.GetVersion(),
		server.WithResourceCapabilities(false, false),
		server.WithToolCapabilities(true),
		server.WithPromptCapabilities(true),
		server.WithToolFilter(mcp.ProxyToolFilter),
	)
}

// initToolGroupMCPServers initializes the MCP proxy servers for all existing tool groups in the database.
func (s *ToolGroupService) initToolGroupMCPServers() error {
	groups, err := s.ListToolGroups()
	if err != nil {
		return fmt.Errorf("failed to list tool groups from DB: %w", err)
	}
	s.groupsMu.Lock()
	defer s.groupsMu.Unlock()

	for _, group := range groups {
		mcpServer := s.newMCPServer(group.Name)
		sseMcpServer := s.newSseMCPServer(group.Name)

		toolNames, err := group.ResolveEffectiveTools(existingGroupToolResolver{ToolResolver: s.mcpService})
		if err != nil {
			// Keep the proxy available if stored selectors cannot be resolved.
			log.Printf(
				"[ERROR] failed to resolve effective tools for tool group %s during startup; the tool group will be initialized as empty: %v",
				group.Name,
				err,
			)
			s.groups[group.Name] = groupMCPServers{streamable: mcpServer, sse: sseMcpServer}
			continue
		}
		// TODO: Log a warning if a group has no tools, ie, len(toolNames) == 0

		for _, name := range toolNames {
			tool, exists := s.mcpService.GetToolInstance(name)
			if !exists {
				// it is possible that a tool group contains a tool that does not exist.
				// this should not prevent server startup, so just skip instead of returning an error.
				// TODO: Add a warning log here.
				continue
			}

			parentServer, err := s.mcpService.GetToolParentServer(name)
			if err != nil {
				return fmt.Errorf("failed to get parent MCP server of the tool %s: %w", name, err)
			}

			if parentServer.Transport == types.TransportSSE {
				sseMcpServer.AddTool(tool, s.mcpService.MCPProxyToolCallHandler)
			} else {
				mcpServer.AddTool(tool, s.mcpService.MCPProxyToolCallHandler)
			}
		}

		s.groups[group.Name] = groupMCPServers{streamable: mcpServer, sse: sseMcpServer}
	}

	return nil
}

// handleToolDeletion is a callback that is called when one or more tools is deleted or disabled.
// It removes the tools from all tool group MCP proxy servers.
func (s *ToolGroupService) handleToolDeletion(tools ...string) {
	s.groupsMu.RLock()
	defer s.groupsMu.RUnlock()

	for _, proxies := range s.groups {
		proxies.streamable.DeleteTools(tools...)
		proxies.sse.DeleteTools(tools...)
	}
}

// handleToolAddition is a callback that is called when a tool is added or (re)enabled in mcpjungle.
// this callback adds the new tool to MCP proxy servers of all groups that include it.
func (s *ToolGroupService) handleToolAddition(newTool string) error {
	// Keep membership resolution and publication on the same group instance.
	s.groupsMu.Lock()
	defer s.groupsMu.Unlock()

	// get all tool groups from the database
	groups, err := s.ListToolGroups()
	if err != nil {
		return fmt.Errorf("failed to list tool groups from DB: %w", err)
	}

	// find all groups that include the added tool
	groupsToUpdate := make([]string, 0, len(groups))
	for i := range groups {
		name := groups[i].Name
		groupTools, err := groups[i].ResolveEffectiveTools(existingGroupToolResolver{ToolResolver: s.mcpService})
		if err != nil {
			return fmt.Errorf("failed to resolve effective tools for group %s: %w", name, err)
		}
		for _, t := range groupTools {
			if t != newTool {
				continue
			}
			// current group includes the added tool, so add the tool instance to the group's MCP server
			groupsToUpdate = append(groupsToUpdate, name)
			// no need to check other tools in this group anymore, so exit the loop and move on to the next group
			break
		}
	}

	newToolInstance, exists := s.mcpService.GetToolInstance(newTool)
	if !exists {
		// this should not happen because the tool should exist if we are in this callback
		return fmt.Errorf("tool instance %s does not exist", newTool)
	}

	parentServer, err := s.mcpService.GetToolParentServer(newTool)
	if err != nil {
		return fmt.Errorf("failed to get parent MCP server of the tool %s: %w", newTool, err)
	}

	for _, name := range groupsToUpdate {
		proxies, exists := s.groups[name]
		if !exists {
			continue
		}
		proxy := proxies.streamable
		if parentServer.Transport == types.TransportSSE {
			proxy = proxies.sse
		}
		proxy.AddTool(newToolInstance, s.mcpService.MCPProxyToolCallHandler)
	}

	return nil
}
