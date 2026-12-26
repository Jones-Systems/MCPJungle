package model

import (
	"time"

	"github.com/mcpjungle/mcpjungle/pkg/types"
	"gorm.io/datatypes"
	"gorm.io/gorm"
)

// UpstreamOAuthPendingSession stores an in-progress OAuth authorization flow for
// an upstream MCP server registration.
type UpstreamOAuthPendingSession struct {
	gorm.Model

	SessionID string `json:"session_id" gorm:"uniqueIndex;not null"`

	// Discovery holds the name with an empty state, including for stdio.
	ServerName string                   `json:"server_name" gorm:"index;uniqueIndex:idx_upstream_oauth_active_name,where:upstream_url <> '' OR state = '';not null"`
	Transport  types.McpServerTransport `json:"transport" gorm:"type:varchar(30);not null"`
	// HTTP and SSE authorization attempts keep the target bound after discovery.
	// Older rows derive it from ServerInput and lack a replacement generation.
	UpstreamURL            string     `json:"-" gorm:"not null;default:''"`
	ReplaceServerID        uint       `json:"-" gorm:"not null;default:0"`
	ReplaceServerCreatedAt *time.Time `json:"-"`

	// ServerInput stores the original RegisterServerInput payload so registration
	// can be resumed after the OAuth callback completes.
	ServerInput datatypes.JSON `json:"server_input" gorm:"type:jsonb;not null"`

	Force bool `json:"force" gorm:"not null;default:false"`

	RedirectURI  string         `json:"redirect_uri"`
	ClientID     string         `json:"client_id"`
	ClientSecret string         `json:"client_secret"`
	Scopes       datatypes.JSON `json:"scopes" gorm:"type:jsonb"`

	State        string    `json:"state" gorm:"index;not null"`
	CodeVerifier string    `json:"code_verifier" gorm:"not null"`
	ExpiresAt    time.Time `json:"expires_at" gorm:"index;not null"`
	// A claimed callback may finish within this deadline even after ExpiresAt.
	ClaimedUntil *time.Time `json:"-"`

	InitiatedBy string `json:"initiated_by"`
}

func (s *UpstreamOAuthPendingSession) BeforeSave(tx *gorm.DB) error {
	s.ExpiresAt = s.ExpiresAt.UTC()
	if s.ClaimedUntil != nil {
		claimedUntil := s.ClaimedUntil.UTC()
		s.ClaimedUntil = &claimedUntil
	}
	normalizeOAuthTimeUpdates(tx, "expires_at", "ExpiresAt", "claimed_until", "ClaimedUntil")
	return nil
}

// UpstreamOAuthSessionResult retains the terminal outcome without credentials
// or callback parameters so that polling can outlive consumption of the attempt.
type UpstreamOAuthSessionResult struct {
	SessionID   string `gorm:"primaryKey;not null"`
	ServerName  string
	Status      string
	ExpiresAt   time.Time
	RetainUntil time.Time `gorm:"index;not null"`
}

func (r *UpstreamOAuthSessionResult) BeforeSave(tx *gorm.DB) error {
	r.RetainUntil = r.RetainUntil.UTC()
	normalizeOAuthTimeUpdates(tx, "retain_until", "RetainUntil")
	return nil
}

// GORM binds map updates directly instead of taking values from the model receiver.
func normalizeOAuthTimeUpdates(tx *gorm.DB, columns ...string) {
	updates, _ := tx.Statement.Dest.(map[string]any)
	for _, column := range columns {
		switch value := updates[column].(type) {
		case time.Time:
			updates[column] = value.UTC()
		case *time.Time:
			if value != nil {
				updates[column] = value.UTC()
			}
		}
	}
}

// UpstreamOAuthToken stores gateway-scoped OAuth credentials for a registered
// upstream MCP server.
type UpstreamOAuthToken struct {
	gorm.Model

	ServerName      string                   `json:"server_name" gorm:"uniqueIndex;not null"`
	Transport       types.McpServerTransport `json:"transport" gorm:"type:varchar(30);not null"`
	ServerID        uint                     `json:"-" gorm:"not null;default:0"`
	ServerCreatedAt *time.Time               `json:"-"`
	UpstreamURL     string                   `json:"-" gorm:"not null;default:''"`

	ClientID     string         `json:"client_id"`
	ClientSecret string         `json:"client_secret"`
	RedirectURI  string         `json:"redirect_uri"`
	Scopes       datatypes.JSON `json:"scopes" gorm:"type:jsonb"`

	AccessToken  string    `json:"access_token"`
	TokenType    string    `json:"token_type"`
	RefreshToken string    `json:"refresh_token"`
	Scope        string    `json:"scope"`
	ExpiresAt    time.Time `json:"expires_at"`
}
