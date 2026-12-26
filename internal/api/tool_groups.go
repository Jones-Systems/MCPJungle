package api

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"net/url"

	"github.com/gin-gonic/gin"
	"github.com/mark3labs/mcp-go/server"
	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/pkg/types"
)

func (s *Server) createToolGroupHandler() gin.HandlerFunc {
	return func(c *gin.Context) {
		var input model.ToolGroup
		if err := c.ShouldBindJSON(&input); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		if err := s.toolGroupService.CreateToolGroup(&input); err != nil {
			handleServiceError(c, err)
			return
		}
		resp := &types.CreateToolGroupResponse{
			ToolGroupEndpoints: getToolGroupEndpoints(c, input.Name),
		}
		c.JSON(http.StatusCreated, resp)
	}
}

// listToolGroupsHandler handles returns a list of all tool groups.
// This API only provides basic information about each tool group, ie, name and description.
func (s *Server) listToolGroupsHandler() gin.HandlerFunc {
	return func(c *gin.Context) {
		groups, err := s.toolGroupService.ListToolGroups()
		if err != nil {
			handleServiceError(c, err)
			return
		}

		resp := make([]*types.ToolGroup, len(groups))
		for i, g := range groups {
			resp[i] = &types.ToolGroup{
				Name:        g.Name,
				Description: g.Description,
			}

			gTools, err := g.GetTools()
			if err != nil {
				c.JSON(
					http.StatusInternalServerError,
					gin.H{"error": fmt.Sprintf("error getting included tools of group %s: %s", g.Name, err.Error())},
				)
				return
			}
			resp[i].IncludedTools = gTools

			gServers, err := g.GetServers()
			if err != nil {
				c.JSON(
					http.StatusInternalServerError,
					gin.H{"error": fmt.Sprintf("error getting included servers of group %s: %s", g.Name, err.Error())},
				)
				return
			}
			resp[i].IncludedServers = gServers

			gExcluded, err := g.GetExcludedTools()
			if err != nil {
				c.JSON(
					http.StatusInternalServerError,
					gin.H{"error": fmt.Sprintf("error getting excluded tools of group %s: %s", g.Name, err.Error())},
				)
				return
			}
			resp[i].ExcludedTools = gExcluded
		}

		c.JSON(http.StatusOK, resp)
	}
}

func (s *Server) getToolGroupHandler() gin.HandlerFunc {
	return func(c *gin.Context) {
		name := c.Param("name")
		if name == "" {
			c.JSON(http.StatusBadRequest, gin.H{"error": "name is required"})
			return
		}

		group, err := s.toolGroupService.GetToolGroup(name)
		if err != nil {
			handleServiceError(c, err)
			return
		}

		resp := &types.GetToolGroupResponse{
			ToolGroup: &types.ToolGroup{
				Name:        group.Name,
				Description: group.Description,
			},
			ToolGroupEndpoints: getToolGroupEndpoints(c, group.Name),
		}

		// Get included tools
		var tools []string
		tools, err = group.GetTools()
		if err != nil {
			c.JSON(
				http.StatusInternalServerError,
				gin.H{"error": fmt.Sprintf("error getting included tools of group: %s", err.Error())},
			)
			return
		}
		resp.IncludedTools = tools

		// Get included servers
		var servers []string
		servers, err = group.GetServers()
		if err != nil {
			c.JSON(
				http.StatusInternalServerError,
				gin.H{"error": fmt.Sprintf("error getting included servers of group: %s", err.Error())},
			)
			return
		}
		resp.IncludedServers = servers

		// Get excluded tools
		var excludedTools []string
		excludedTools, err = group.GetExcludedTools()
		if err != nil {
			c.JSON(
				http.StatusInternalServerError,
				gin.H{"error": fmt.Sprintf("error getting excluded tools of group: %s", err.Error())},
			)
			return
		}
		resp.ExcludedTools = excludedTools

		c.JSON(http.StatusOK, resp)
	}
}

func (s *Server) getToolGroupEffectiveToolsHandler() gin.HandlerFunc {
	return func(c *gin.Context) {
		name := c.Param("name")
		if name == "" {
			c.JSON(http.StatusBadRequest, gin.H{"error": "name is required"})
			return
		}

		tools, err := s.toolGroupService.ResolveEffectiveTools(name)
		if err != nil {
			handleServiceError(c, err)
			return
		}

		c.JSON(http.StatusOK, gin.H{"tools": tools})
	}
}

func (s *Server) deleteToolGroupHandler() gin.HandlerFunc {
	return func(c *gin.Context) {
		name := c.Param("name")
		if name == "" {
			c.JSON(http.StatusBadRequest, gin.H{"error": "name is required"})
			return
		}

		err := s.toolGroupService.DeleteToolGroup(name)
		if err != nil {
			handleServiceError(c, err)
			return
		}

		// TODO: return 404 if the group did not exist.
		//  The tool group service should return ErrToolGroupNotFound if the group does not exist.
		//  The CLI should then handle this and output "group does not exist".
		c.Status(http.StatusNoContent)
	}
}

func (s *Server) updateToolGroupHandler() gin.HandlerFunc {
	return func(c *gin.Context) {
		name := c.Param("name")
		if name == "" {
			c.JSON(http.StatusBadRequest, gin.H{"error": "group name is required"})
			return
		}

		var input model.ToolGroup
		if err := c.ShouldBindJSON(&input); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}

		originalConf, err := s.toolGroupService.UpdateToolGroup(name, &input)
		if err != nil {
			handleServiceError(c, err)
			return
		}

		// create and send response object
		resp := &types.UpdateToolGroupResponse{
			Name: name,
			Old: &types.ToolGroup{
				Name:        originalConf.Name,
				Description: originalConf.Description,
			},
			New: &types.ToolGroup{
				Name:        input.Name,
				Description: input.Description,
			},
		}

		var origTools []string
		origTools, err = originalConf.GetTools()
		if err != nil {
			c.JSON(
				http.StatusInternalServerError,
				gin.H{"error": fmt.Sprintf("error getting included tools of the original group config: %s", err.Error())},
			)
			return
		}
		resp.Old.IncludedTools = origTools

		var origServers []string
		origServers, err = originalConf.GetServers()
		if err != nil {
			c.JSON(
				http.StatusInternalServerError,
				gin.H{"error": fmt.Sprintf("error getting included servers of the original group config: %s", err.Error())},
			)
			return
		}
		resp.Old.IncludedServers = origServers

		var origExcluded []string
		origExcluded, err = originalConf.GetExcludedTools()
		if err != nil {
			c.JSON(
				http.StatusInternalServerError,
				gin.H{"error": fmt.Sprintf("error getting excluded tools of the original group config: %s", err.Error())},
			)
			return
		}
		resp.Old.ExcludedTools = origExcluded

		var newTools []string
		newTools, err = input.GetTools()
		if err != nil {
			c.JSON(
				http.StatusInternalServerError,
				gin.H{"error": fmt.Sprintf("error getting included tools of the new group config: %s", err.Error())},
			)
			return
		}
		resp.New.IncludedTools = newTools

		var newServers []string
		newServers, err = input.GetServers()
		if err != nil {
			c.JSON(
				http.StatusInternalServerError,
				gin.H{"error": fmt.Sprintf("error getting included servers of the new group config: %s", err.Error())},
			)
			return
		}
		resp.New.IncludedServers = newServers

		var newExcluded []string
		newExcluded, err = input.GetExcludedTools()
		if err != nil {
			c.JSON(
				http.StatusInternalServerError,
				gin.H{"error": fmt.Sprintf("error getting excluded tools of the new group config: %s", err.Error())},
			)
			return
		}
		resp.New.ExcludedTools = newExcluded

		c.JSON(http.StatusOK, resp)
	}
}

func (s *Server) toolGroupTransportHandler(serve func(*mcpHTTPTransports, http.ResponseWriter, *http.Request)) gin.HandlerFunc {
	return func(c *gin.Context) {
		name := c.Param("name")
		transports := s.getGroupTransports(name)
		if transports == nil {
			c.JSON(http.StatusNotFound, gin.H{"error": fmt.Sprintf("tool group not found: %s", name)})
			return
		}
		serve(transports, c.Writer, c.Request)
	}
}

func (s *Server) getGroupTransports(name string) *mcpHTTPTransports {
	s.transportsMu.Lock()
	defer s.transportsMu.Unlock()
	if s.transportsStopped || s.toolGroupService == nil {
		return nil
	}
	streamable, sse, exists := s.toolGroupService.GetToolGroupMCPServers(name)
	if !exists {
		return nil
	}
	// The proxy pointer identifies a single incarnation of the group, even if
	// a group with the same name is recreated before its deletion hook runs.
	transports := s.groupTransports[streamable]
	if transports == nil {
		basePath := fmt.Sprintf("%s/groups/%s", V0PathPrefix, name)
		transports = newMCPHTTPTransports(streamable, sse, basePath, inboundSessionIdleTTL)
		s.groupTransports[streamable] = transports
	}
	return transports
}

func (s *Server) retireGroupTransports(proxy *server.MCPServer) {
	s.transportsMu.Lock()
	transports := s.groupTransports[proxy]
	delete(s.groupTransports, proxy)
	s.transportsMu.Unlock()
	if transports != nil {
		if err := transports.shutdown(context.Background()); err != nil {
			log.Printf("[server] Failed to shut down deleted tool group's MCP transports: %v", err)
		}
	}
}

// getToolGroupEndpoints deduces the proxy MCP server endpoint URLs for a given tool group.
// It returns the streamable HTTP endpoint and the SSE endpoints
func getToolGroupEndpoints(c *gin.Context, groupName string) *types.ToolGroupEndpoints {
	// This logic of creating the API endpoints is duplicated from internal/api/server.go
	// TODO: centralize this logic into one place and use that everywhere.
	scheme := "http"
	if c.Request.TLS != nil || c.GetHeader("X-Forwarded-Proto") == "https" {
		scheme = "https"
	}
	endpointURL := &url.URL{
		Scheme: scheme,
		Host:   c.Request.Host,
		Path:   fmt.Sprintf("%s/groups/%s", V0PathPrefix, groupName),
	}
	baseEndpoint := endpointURL.String()

	return &types.ToolGroupEndpoints{
		StreamableHTTPEndpoint: baseEndpoint + "/mcp",
		SSEEndpoint:            baseEndpoint + "/sse",
		SSEMessageEndpoint:     baseEndpoint + "/message",
	}
}
