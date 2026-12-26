package api

import (
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/internal/service/mcp"
	"github.com/mcpjungle/mcpjungle/pkg/apierrors"
	"github.com/mcpjungle/mcpjungle/pkg/types"
)

type dashboardToggleRequest struct {
	Name    string `json:"name"`
	Enabled bool   `json:"enabled"`
}

type dashboardRegisterServerResponse struct {
	Name                  string                                    `json:"name,omitempty"`
	Transport             string                                    `json:"transport,omitempty"`
	Enabled               bool                                      `json:"enabled,omitempty"`
	Description           string                                    `json:"description,omitempty"`
	AuthorizationRequired *types.UpstreamOAuthAuthorizationRequired `json:"authorization_required,omitempty"`
}

type dashboardOAuthSessionResponse struct {
	SessionID  string     `json:"session_id"`
	Status     string     `json:"status"`
	ServerName string     `json:"server_name,omitempty"`
	ExpiresAt  *time.Time `json:"expires_at,omitempty"`
	Error      string     `json:"error,omitempty"`
}

func (s *Server) dashboardRegisterServerHandler() gin.HandlerFunc {
	return func(c *gin.Context) {
		var input types.RegisterServerInput
		if err := c.ShouldBindJSON(&input); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}

		// The dashboard owns its callback. Only the separate CLI flow accepts a client redirect.
		input.OAuthRedirectURI = ""
		if s.requestPolicy.publicURL != "" || s.requestPolicy.trustedAuthority(c.Request, true) {
			callback := "/api/dashboard/oauth/callback"
			if mode, _ := c.Get("mode"); mode != model.ModeDev {
				callback = dashboardOAuthReturn
			}
			input.OAuthRedirectURI = s.requestBaseURL(c) + callback
		}
		server, err := createServerModelFromInput(&input)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}

		err = s.mcpService.RegisterMcpServerWithOAuthSupport(c.Request.Context(), &input, server, false, "dashboard")
		if err != nil {
			var oauthErr *mcp.UpstreamOAuthAuthorizationPendingError
			if errors.As(err, &oauthErr) {
				c.JSON(http.StatusAccepted, dashboardRegisterServerResponse{
					AuthorizationRequired: &types.UpstreamOAuthAuthorizationRequired{
						SessionID:        oauthErr.SessionID,
						AuthorizationURL: oauthErr.AuthorizationURL,
						ExpiresAt:        oauthErr.ExpiresAt,
					},
				})
				return
			}
			registrationContractError(c, err)
			return
		}

		c.JSON(http.StatusCreated, dashboardRegisterServerResponse{
			Name:        server.Name,
			Transport:   string(server.Transport),
			Enabled:     server.Enabled,
			Description: server.Description,
		})
	}
}

func (s *Server) dashboardDeleteServerHandler() gin.HandlerFunc {
	return func(c *gin.Context) {
		if err := s.mcpService.DeregisterMcpServer(c.Param("name")); err != nil {
			registrationContractError(c, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"deleted": true})
	}
}

func (s *Server) dashboardSetServerEnabledHandler() gin.HandlerFunc {
	return func(c *gin.Context) {
		var input dashboardToggleRequest
		if err := c.ShouldBindJSON(&input); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}

		if err := s.mcpService.SetDashboardServerEnabled(c.Param("name"), input.Enabled); err != nil {
			handleServiceError(c, err)
			return
		}

		c.JSON(http.StatusOK, gin.H{"name": c.Param("name"), "enabled": input.Enabled})
	}
}

func (s *Server) dashboardSetToolEnabledHandler() gin.HandlerFunc {
	return func(c *gin.Context) {
		var input dashboardToggleRequest
		if err := c.ShouldBindJSON(&input); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}

		entity, err := dashboardToggleName(c, input)
		if err != nil {
			handleServiceError(c, err)
			return
		}
		if input.Enabled {
			_, err = s.mcpService.EnableTools(entity)
		} else {
			_, err = s.mcpService.DisableTools(entity)
		}
		if err != nil {
			handleServiceError(c, err)
			return
		}

		c.JSON(http.StatusOK, gin.H{"name": entity, "enabled": input.Enabled})
	}
}

func (s *Server) dashboardSetPromptEnabledHandler() gin.HandlerFunc {
	return func(c *gin.Context) {
		var input dashboardToggleRequest
		if err := c.ShouldBindJSON(&input); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}

		entity, err := dashboardToggleName(c, input)
		if err != nil {
			handleServiceError(c, err)
			return
		}
		if input.Enabled {
			_, err = s.mcpService.EnablePrompts(entity)
		} else {
			_, err = s.mcpService.DisablePrompts(entity)
		}
		if err != nil {
			handleServiceError(c, err)
			return
		}

		c.JSON(http.StatusOK, gin.H{"name": entity, "enabled": input.Enabled})
	}
}

func dashboardToggleName(c *gin.Context, input dashboardToggleRequest) (string, error) {
	if name := c.Param("name"); name != "" {
		return name, nil
	}
	if input.Name == "" {
		return "", fmt.Errorf("name is required: %w", apierrors.ErrInvalidInput)
	}
	return input.Name, nil
}
