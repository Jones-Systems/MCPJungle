package api

import (
	"errors"
	"fmt"
	"html"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/mcpjungle/mcpjungle/internal/service/mcp"
	"github.com/mcpjungle/mcpjungle/pkg/apierrors"
)

const dashboardOAuthReturn = "/dashboard/oauth/return"

func (s *Server) dashboardOAuthCallbackHandler() gin.HandlerFunc {
	return func(c *gin.Context) {
		ctx := c.Request.Context()
		code := c.Query("code")
		state := c.Query("state")
		oauthError := c.Query("error")
		errorDescription := c.Query("error_description")

		if oauthError != "" {
			if state != "" {
				_ = s.mcpService.FailUpstreamOAuthSession(ctx, state)
			}
			renderDashboardOAuthHTML(c, http.StatusBadRequest, "Authorization failed", safeOAuthErrorMessage(oauthError, errorDescription))
			return
		}
		if code == "" || state == "" {
			renderDashboardOAuthHTML(c, http.StatusBadRequest, "Authorization failed", "Missing required OAuth callback parameters.")
			return
		}

		session, err := s.mcpService.GetPendingUpstreamOAuthSessionByState(ctx, state)
		if err == nil {
			_, err = s.mcpService.CompleteUpstreamOAuthSession(ctx, session.SessionID, code, state)
		}
		if err != nil {
			renderDashboardOAuthHTML(c, dashboardOAuthErrorStatus(err), "Authorization failed", safeOAuthCallbackError(err))
			return
		}
		renderDashboardOAuthHTML(c, http.StatusOK, "Authorization successful", "Authorization successful. You can close this tab and return to MCPJungle.")
	}
}

func (s *Server) dashboardOAuthSessionHandler() gin.HandlerFunc {
	return func(c *gin.Context) {
		result, err := s.mcpService.GetUpstreamOAuthSessionStatus(c.Request.Context(), c.Param("id"))
		if err != nil {
			handleServiceError(c, err)
			return
		}
		var message string
		switch result.Status {
		case mcp.OAuthSessionFailed:
			message = "OAuth authorization could not be completed. Start registration again."
		case mcp.OAuthSessionExpired:
			message = "OAuth authorization expired. Start registration again."
		case mcp.OAuthSessionCancelled:
			message = "OAuth authorization was cancelled. Start registration again."
		}
		c.JSON(http.StatusOK, dashboardOAuthSessionResponse{
			SessionID: result.SessionID, Status: result.Status, ServerName: result.ServerName,
			ExpiresAt: &result.ExpiresAt, Error: message,
		})
	}
}

func (s *Server) dashboardCancelOAuthSessionHandler() gin.HandlerFunc {
	return func(c *gin.Context) {
		if err := s.mcpService.CancelUpstreamOAuthSession(c.Request.Context(), c.Param("id")); err != nil {
			if errors.Is(err, mcp.ErrUpstreamOAuthSessionCompleted) {
				c.JSON(http.StatusConflict, gin.H{"error": "OAuth authorization already completed."})
				return
			}
			handleServiceError(c, err)
			return
		}
		c.Status(http.StatusNoContent)
	}
}

func renderDashboardOAuthHTML(c *gin.Context, status int, title, message string) {
	c.Header("Content-Type", "text/html; charset=utf-8")
	c.String(status, fmt.Sprintf(`<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>%s</title>
  <style>
    body { font-family: ui-sans-serif, system-ui, sans-serif; background: #f6f8fa; color: #1f2328; margin: 0; }
    main { max-width: 560px; margin: 64px auto; padding: 24px; background: #fff; border: 1px solid #d0d7de; border-radius: 16px; box-shadow: 0 12px 32px rgba(31,35,40,.08); }
    h1 { margin: 0 0 12px; font-size: 1.25rem; }
    p { margin: 0; line-height: 1.5; color: #57606a; }
  </style>
</head>
<body>
  <main>
    <h1>%s</h1>
    <p>%s</p>
  </main>
</body>
</html>`, html.EscapeString(title), html.EscapeString(title), html.EscapeString(message)))
}

func safeOAuthCallbackError(err error) string {
	switch {
	case errors.Is(err, apierrors.ErrNotFound):
		return "OAuth session was not found. Start registration again."
	case errors.Is(err, apierrors.ErrInvalidInput):
		if strings.Contains(err.Error(), "expired") {
			return "OAuth authorization expired. Start registration again."
		}
		return "OAuth authorization could not be completed. Start registration again."
	default:
		return "OAuth authorization could not be completed. Check the MCPJungle server logs for details."
	}
}

func safeOAuthErrorMessage(oauthError, errorDescription string) string {
	if errorDescription != "" {
		return fmt.Sprintf("OAuth authorization failed: %s.", errorDescription)
	}
	if oauthError != "" {
		return fmt.Sprintf("OAuth authorization failed: %s.", oauthError)
	}
	return "OAuth authorization failed."
}

func dashboardOAuthErrorStatus(err error) int {
	var conflict *mcp.RegistrationConflict
	if errors.As(err, &conflict) {
		return http.StatusConflict
	}
	if errors.Is(err, apierrors.ErrNotFound) || errors.Is(err, apierrors.ErrInvalidInput) {
		return http.StatusBadRequest
	}
	return http.StatusInternalServerError
}
