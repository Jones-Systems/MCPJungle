package mcp

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"

	mcpgoclient "github.com/mark3labs/mcp-go/client"
	mcpgotransport "github.com/mark3labs/mcp-go/client/transport"
	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/pkg/apierrors"
	"github.com/mcpjungle/mcpjungle/pkg/types"
	"gorm.io/datatypes"
	"gorm.io/gorm"
)

// upstreamOAuthPendingSessionTTL defines how long a pending upstream OAuth
// registration can remain incomplete before operators need to restart the flow.
const upstreamOAuthPendingSessionTTL = 10 * time.Minute

var errUpstreamOAuthDCRUnsupported = errors.New("upstream OAuth provider does not support dynamic client registration")

func upstreamOAuthDCRUnsupportedUserError() error {
	return fmt.Errorf(
		"upstream OAuth provider does not support dynamic client registration, and mcpjungle does not yet support the OAuth client identification flow required by this provider. Hint: if you already have provider-issued OAuth client credentials, retry registration by supplying the oauth_client_id and oauth_client_secret in the MCP server configuration",
	)
}

// UpstreamOAuthAuthorizationPendingError signals that upstream registration
// must pause until an operator completes an OAuth authorization step.
type UpstreamOAuthAuthorizationPendingError struct {
	SessionID        string
	AuthorizationURL string
	ExpiresAt        time.Time
}

func (e *UpstreamOAuthAuthorizationPendingError) Error() string {
	return "upstream OAuth authorization required"
}

type upstreamOAuthTokenStore struct {
	db         *gorm.DB
	serverName string
	transport  types.McpServerTransport
	tokenID    uint
	createdAt  time.Time
}

func (s *upstreamOAuthTokenStore) tokens(ctx context.Context) *gorm.DB {
	return s.db.WithContext(ctx).Model(&model.UpstreamOAuthToken{}).
		Where("server_name = ? AND transport = ? AND id = ? AND created_at = ?", s.serverName, s.transport, s.tokenID, s.createdAt).
		Where("server_id <> 0 AND server_created_at IS NOT NULL AND upstream_url <> ''")
}

// GetToken loads the token for the registered connection's credential generation.
func (s *upstreamOAuthTokenStore) GetToken(ctx context.Context) (*mcpgotransport.Token, error) {
	var record model.UpstreamOAuthToken
	if err := s.tokens(ctx).First(&record).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, mcpgotransport.ErrNoToken
		}
		return nil, err
	}
	if record.AccessToken == "" {
		return nil, mcpgotransport.ErrNoToken
	}
	return &mcpgotransport.Token{
		AccessToken:  record.AccessToken,
		TokenType:    record.TokenType,
		RefreshToken: record.RefreshToken,
		Scope:        record.Scope,
		ExpiresAt:    record.ExpiresAt,
	}, nil
}

// SaveToken refreshes the existing credentials. A retired connection cannot
// recreate its row or write into the replacement's credential generation.
func (s *upstreamOAuthTokenStore) SaveToken(ctx context.Context, token *mcpgotransport.Token) error {
	result := s.tokens(ctx).Updates(map[string]any{
		"access_token": token.AccessToken, "token_type": token.TokenType,
		"refresh_token": token.RefreshToken, "scope": token.Scope, "expires_at": token.ExpiresAt,
	})
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != 1 {
		return mcpgotransport.ErrNoToken
	}
	return nil
}

func upstreamOAuthCredentialsForServer(ctx context.Context, db *gorm.DB, server *model.McpServer) (*model.UpstreamOAuthToken, error) {
	record, err := getStoredUpstreamOAuthToken(db.WithContext(ctx), server.Name)
	if errors.Is(err, apierrors.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to load stored OAuth token for server %s: %w", server.Name, err)
	}
	// A pre-upgrade attempt could store credentials for a different URL under
	// this name. Only a verified target and generation can reuse credentials.
	if record.Transport != server.Transport || record.UpstreamURL == "" || record.ServerID == 0 ||
		record.ServerID != server.ID || record.ServerCreatedAt == nil || !record.ServerCreatedAt.Equal(server.CreatedAt) {
		return nil, nil
	}
	target, err := upstreamOAuthURL(server)
	if err != nil {
		return nil, err
	}
	if record.UpstreamURL != target {
		return nil, nil
	}
	return record, nil
}

func storedUpstreamOAuthConfig(ctx context.Context, db *gorm.DB, server *model.McpServer) (*mcpgoclient.OAuthConfig, error) {
	record, err := upstreamOAuthCredentialsForServer(ctx, db, server)
	if err != nil || record == nil {
		return nil, err
	}
	if record.AccessToken == "" && record.RefreshToken == "" {
		return nil, nil
	}
	scopes, err := scopesFromJSON(record.Scopes)
	if err != nil {
		return nil, fmt.Errorf("failed to decode stored OAuth scopes for server %s: %w", server.Name, err)
	}
	return &mcpgoclient.OAuthConfig{
		ClientID: record.ClientID, ClientSecret: record.ClientSecret, RedirectURI: record.RedirectURI,
		Scopes: scopes, PKCEEnabled: true,
		TokenStore: &upstreamOAuthTokenStore{
			db: db, serverName: record.ServerName, transport: record.Transport, tokenID: record.ID, createdAt: record.CreatedAt,
		},
	}, nil
}

// scopesToJSON converts a scope list into the JSON form stored in the DB.
func scopesToJSON(scopes []string) datatypes.JSON {
	if len(scopes) == 0 {
		return []byte("[]")
	}
	data, _ := json.Marshal(scopes)
	return data
}

// scopesFromJSON reads a stored scope list from the DB.
func scopesFromJSON(data datatypes.JSON) ([]string, error) {
	if len(data) == 0 {
		return nil, nil
	}
	var scopes []string
	if err := json.Unmarshal(data, &scopes); err != nil {
		return nil, err
	}
	return scopes, nil
}

// ScopesFromJSONForAPI exposes the shared scope-decoding helper to the API layer.
func ScopesFromJSONForAPI(data datatypes.JSON) ([]string, error) {
	return scopesFromJSON(data)
}

// createServerFromRegisterInput rebuilds a transport-specific McpServer model
// from a saved RegisterServerInput payload.
func createServerFromRegisterInput(input *types.RegisterServerInput) (*model.McpServer, error) {
	transport, err := types.ValidateTransport(input.Transport)
	if err != nil {
		return nil, err
	}
	sessionMode, err := types.ValidateSessionMode(input.SessionMode)
	if err != nil {
		return nil, err
	}

	switch transport {
	case types.TransportStreamableHTTP:
		return model.NewStreamableHTTPServer(
			input.Name,
			input.Description,
			input.URL,
			input.BearerToken,
			input.Headers,
			sessionMode,
		)
	case types.TransportStdio:
		return model.NewStdioServer(
			input.Name,
			input.Description,
			input.Command,
			input.Args,
			input.Env,
			sessionMode,
		)
	default:
		return model.NewSSEServer(
			input.Name,
			input.Description,
			input.URL,
			input.BearerToken,
			sessionMode,
		)
	}
}

// prepareOAuthConfig builds the mcp-go OAuth client configuration used for
// upstream authorization bootstrap and later token-backed runtime calls.
func prepareOAuthConfig(input *types.RegisterServerInput, tokenStore mcpgotransport.TokenStore) mcpgoclient.OAuthConfig {
	return mcpgoclient.OAuthConfig{
		ClientID:     input.OAuthClientID,
		ClientSecret: input.OAuthClientSecret,
		RedirectURI:  input.OAuthRedirectURI,
		Scopes:       input.OAuthScopes,
		TokenStore:   tokenStore,
		PKCEEnabled:  true,
	}
}

// bootstrapUpstreamOAuth starts provider discovery while the registration worker
// and database reservation still belong to this request.
func (m *MCPService) bootstrapUpstreamOAuth(ctx context.Context, input *types.RegisterServerInput, server *model.McpServer, session *model.UpstreamOAuthPendingSession, worker *registrationWorker) error {
	if input == nil || input.OAuthRedirectURI == "" {
		return fmt.Errorf(
			"upstream server requires OAuth authorization, but oauth_redirect_uri was not provided: %w",
			errors.Join(apierrors.ErrInvalidInput, apierrors.ErrUpstreamOAuthRequired),
		)
	}

	// Resume must rebuild the same registration even when the caller supplied
	// separate input and model values.
	_, target, err := oauthServerFromInput(input, session)
	if err != nil {
		return err
	}
	if target != session.UpstreamURL {
		return conflict("definition_mismatch")
	}

	oauthInput := *input
	oauthInput.Description = server.Description
	oauthInput.SessionMode = string(server.SessionMode)
	tokenStore := mcpgoclient.NewMemoryTokenStore()
	c, err := m.connectUpstreamOAuth(ctx, server, &oauthInput, tokenStore)
	if err == nil {
		return m.finishUpstreamRegistration(ctx, server, session, c, nil, worker)
	}
	handler, err := oauthAuthorizationHandler(err)
	if err != nil {
		return err
	}

	if handler.GetClientID() == "" {
		clientID, clientSecret, err := registerOAuthClientWithoutEmptyScope(ctx, handler, &oauthInput, "mcpjungle-"+server.Name)
		if err != nil {
			if errors.Is(err, errUpstreamOAuthDCRUnsupported) {
				return upstreamOAuthDCRUnsupportedUserError()
			}
			return fmt.Errorf("failed to dynamically register OAuth client: %w", err)
		}
		oauthInput.OAuthClientID, oauthInput.OAuthClientSecret = clientID, clientSecret
		c, err := m.connectUpstreamOAuth(ctx, server, &oauthInput, tokenStore)
		if err == nil {
			return m.finishUpstreamRegistration(ctx, server, session, c, nil, worker)
		}
		handler, err = oauthAuthorizationHandler(err)
		if err != nil {
			return fmt.Errorf("failed to rebuild OAuth handler after dynamic client registration: %w", err)
		}
	}

	codeVerifier, err := mcpgoclient.GenerateCodeVerifier()
	if err != nil {
		return fmt.Errorf("failed to generate PKCE code verifier: %w", err)
	}
	state, err := mcpgoclient.GenerateState()
	if err != nil {
		return fmt.Errorf("failed to generate OAuth state: %w", err)
	}
	authURL, err := handler.GetAuthorizationURL(ctx, state, mcpgoclient.GenerateCodeChallenge(codeVerifier))
	if err != nil {
		return fmt.Errorf("failed to build OAuth authorization URL: %w", err)
	}

	inputJSON, err := json.Marshal(&oauthInput)
	if err != nil {
		return fmt.Errorf("failed to serialize server registration input: %w", err)
	}
	now := time.Now().UTC()
	expiresAt := now.Add(upstreamOAuthPendingSessionTTL)
	updated := oauthAttempt(m.db.WithContext(ctx), session).Where("state = '' AND expires_at > ?", now).
		Updates(map[string]any{
			"server_input": datatypes.JSON(inputJSON), "redirect_uri": oauthInput.OAuthRedirectURI,
			"client_id": handler.GetClientID(), "client_secret": handler.GetClientSecret(),
			"scopes": scopesToJSON(oauthInput.OAuthScopes), "state": state, "code_verifier": codeVerifier,
			"expires_at": expiresAt,
		})
	if updated.Error != nil {
		return fmt.Errorf("failed to persist upstream OAuth session: %w", updated.Error)
	}
	if updated.RowsAffected != 1 {
		return conflict("oauth_session_unavailable")
	}

	return &UpstreamOAuthAuthorizationPendingError{SessionID: session.SessionID, AuthorizationURL: authURL, ExpiresAt: expiresAt}
}

func oauthAuthorizationHandler(err error) (*mcpgotransport.OAuthHandler, error) {
	var cleanup *ConnectionCleanupError
	var oauthErr *mcpgoclient.OAuthAuthorizationRequiredError
	if errors.As(err, &cleanup) || !errors.As(err, &oauthErr) {
		return nil, err
	}
	if oauthErr.Handler == nil {
		return nil, fmt.Errorf("upstream server requires OAuth authorization but returned no OAuth handler")
	}
	return oauthErr.Handler, nil
}

func (m *MCPService) connectUpstreamOAuth(ctx context.Context, server *model.McpServer, input *types.RegisterServerInput, tokenStore mcpgotransport.TokenStore) (*mcpgoclient.Client, error) {
	config := prepareOAuthConfig(input, tokenStore)
	var c *mcpgoclient.Client
	var err error
	switch server.Transport {
	case types.TransportStreamableHTTP:
		conf, configErr := server.GetStreamableHTTPConfig()
		if configErr != nil {
			return nil, configErr
		}
		c, err = mcpgoclient.NewOAuthStreamableHttpClient(conf.URL, config, prepareSHTTPClientOptions(server.Name, conf)...)
		if err == nil {
			_, err = initializeHTTPClient(ctx, c, conf.URL, m.mcpServerInitReqTimeoutSec)
		}
	case types.TransportSSE:
		conf, configErr := server.GetSSEConfig()
		if configErr != nil {
			return nil, configErr
		}
		c, err = mcpgoclient.NewOAuthSSEClient(conf.URL, config)
		if err == nil {
			err = c.Start(ctx)
			if err == nil {
				_, err = c.Initialize(ctx, defaultSSEInitializeRequest())
			}
		}
	default:
		return nil, fmt.Errorf("unsupported transport type for OAuth: %s", server.Transport)
	}
	if err != nil && c != nil {
		if closeErr := c.Close(); closeErr != nil {
			err = errors.Join(err, &ConnectionCleanupError{Err: closeErr})
		}
		return nil, err
	}
	return c, err
}

// registerOAuthClientWithoutEmptyScope performs dynamic client registration but
// omits the "scope" field entirely when no explicit scopes were configured.
func registerOAuthClientWithoutEmptyScope(
	ctx context.Context,
	handler *mcpgotransport.OAuthHandler,
	input *types.RegisterServerInput,
	clientName string,
) (string, string, error) {
	metadata, err := handler.GetServerMetadata(ctx)
	if err != nil {
		return "", "", fmt.Errorf("failed to get server metadata: %w", err)
	}
	if metadata.RegistrationEndpoint == "" {
		return "", "", errUpstreamOAuthDCRUnsupported
	}

	regRequest := map[string]any{
		"client_name":                clientName,
		"redirect_uris":              []string{input.OAuthRedirectURI},
		"token_endpoint_auth_method": "none",
		"grant_types":                []string{"authorization_code", "refresh_token"},
		"response_types":             []string{"code"},
	}
	if len(input.OAuthScopes) > 0 {
		regRequest["scope"] = joinScopes(input.OAuthScopes)
	}
	if input.OAuthClientSecret != "" {
		regRequest["token_endpoint_auth_method"] = "client_secret_basic"
	}

	reqBody, err := json.Marshal(regRequest)
	if err != nil {
		return "", "", fmt.Errorf("failed to marshal registration request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, metadata.RegistrationEndpoint, bytes.NewReader(reqBody))
	if err != nil {
		return "", "", fmt.Errorf("failed to create registration request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", "", fmt.Errorf("failed to send registration request: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
		if resp.StatusCode == http.StatusForbidden {
			return "", "", errUpstreamOAuthDCRUnsupported
		}
		body, _ := io.ReadAll(resp.Body)
		var oauthErr struct {
			Error            string `json:"error"`
			ErrorDescription string `json:"error_description,omitempty"`
		}
		if err := json.Unmarshal(body, &oauthErr); err == nil && oauthErr.Error != "" {
			if oauthErr.ErrorDescription != "" {
				return "", "", fmt.Errorf("OAuth error: %s - %s", oauthErr.Error, oauthErr.ErrorDescription)
			}
			return "", "", fmt.Errorf("OAuth error: %s", oauthErr.Error)
		}
		return "", "", fmt.Errorf("registration request failed with status %d: %s", resp.StatusCode, body)
	}

	var regResponse struct {
		ClientID     string `json:"client_id"`
		ClientSecret string `json:"client_secret,omitempty"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&regResponse); err != nil {
		return "", "", fmt.Errorf("failed to decode registration response: %w", err)
	}
	return regResponse.ClientID, regResponse.ClientSecret, nil
}

func joinScopes(scopes []string) string {
	if len(scopes) == 0 {
		return ""
	}
	result := scopes[0]
	for i := 1; i < len(scopes); i++ {
		result += " " + scopes[i]
	}
	return result
}

// generateOAuthSessionID creates a cryptographically random identifier for a
// pending upstream OAuth registration session.
func generateOAuthSessionID() (string, error) {
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}

// CompleteUpstreamOAuthSession claims the callback, verifies the candidate
// credentials with the upstream, and publishes the registration and outcome.
func (m *MCPService) CompleteUpstreamOAuthSession(ctx context.Context, sessionID, code, state string) (_ *model.McpServer, resultErr error) {
	if sessionID == "" || code == "" || state == "" {
		return nil, fmt.Errorf("session_id, code and state are required: %w", apierrors.ErrInvalidInput)
	}

	now := time.Now()
	if err := m.sweepUpstreamOAuthSessions(ctx, now); err != nil {
		return nil, err
	}
	match := model.UpstreamOAuthPendingSession{SessionID: sessionID}
	session, err := pendingOAuthSession(m.db.WithContext(ctx), match)
	if errors.Is(err, apierrors.ErrNotFound) {
		result, lookupErr := findOAuthSessionResult(m.db.WithContext(ctx), sessionID, now)
		if lookupErr == nil && result.Status == OAuthSessionExpired {
			return nil, errOAuthSessionExpired
		}
		if lookupErr != nil && !errors.Is(lookupErr, apierrors.ErrNotFound) {
			return nil, lookupErr
		}
	}
	if err != nil {
		return nil, err
	}
	if state != session.State {
		return nil, fmt.Errorf("upstream OAuth session state mismatch: %w", apierrors.ErrInvalidInput)
	}

	now = time.Now().UTC()
	if !session.ExpiresAt.After(now) {
		if err := m.expireOAuthSessions(ctx, now, match, 1); err != nil {
			return nil, err
		}
		return nil, errOAuthSessionExpired
	}
	// Track the callback before claiming the row. Once the claim succeeds,
	// cancellation can always find this callback until it releases the name.
	ctx, cancel := context.WithCancel(ctx)
	completion := &oauthCompletion{cancel: cancel, done: make(chan struct{})}
	if _, exists := m.oauthCompletions.LoadOrStore(sessionID, completion); exists {
		cancel()
		return nil, conflict("oauth_session_unavailable")
	}
	defer func() {
		cancel()
		close(completion.done)
		m.oauthCompletions.Delete(sessionID)
	}()

	claimedUntil := now.Add(RegistrationDeadline + oauthCleanupTimeout)
	claimed := oauthAttempt(m.db.WithContext(ctx), session).
		Where("state = ? AND expires_at > ? AND claimed_until IS NULL", state, now).
		Update("claimed_until", claimedUntil)
	if claimed.Error != nil {
		return nil, claimed.Error
	}
	if claimed.RowsAffected != 1 {
		return nil, conflict("oauth_session_unavailable")
	}
	defer func() {
		if resultErr == nil {
			return
		}
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), oauthCleanupTimeout)
		defer cancel()
		err := m.db.WithContext(cleanupCtx).Transaction(func(tx *gorm.DB) error {
			attempt := oauthAttempt(tx, session).Where("state = ? AND claimed_until IS NOT NULL", state)
			return consumeOAuthSession(tx, attempt, session, OAuthSessionFailed, time.Now())
		})
		var unavailable *RegistrationConflict
		if err != nil && !errors.As(err, &unavailable) {
			log.Printf("[WARN] failed to record upstream OAuth completion failure: %v", err)
		}
	}()

	var input types.RegisterServerInput
	if err := json.Unmarshal(session.ServerInput, &input); err != nil {
		return nil, fmt.Errorf("failed to decode stored server registration input: %w", err)
	}
	server, target, err := oauthServerFromInput(&input, session)
	if err != nil {
		return nil, err
	}
	if session.UpstreamURL == "" {
		// Bind a resumable session written by an older version before any OAuth I/O.
		updated := oauthAttempt(m.db.WithContext(ctx), session).Where("claimed_until IS NOT NULL").Update("upstream_url", target)
		if updated.Error != nil {
			return nil, updated.Error
		}
		if updated.RowsAffected != 1 {
			return nil, conflict("oauth_session_unavailable")
		}
		session.UpstreamURL = target
	} else if target != session.UpstreamURL {
		return nil, conflict("definition_mismatch")
	}

	input.OAuthRedirectURI = session.RedirectURI
	input.OAuthClientID = session.ClientID
	input.OAuthClientSecret = session.ClientSecret
	input.OAuthScopes, err = scopesFromJSON(session.Scopes)
	if err != nil {
		return nil, fmt.Errorf("failed to decode stored OAuth scopes: %w", err)
	}

	workerCtx, worker, err := m.beginRegistration(ctx, server.Name, "", false)
	if err != nil {
		return nil, err
	}
	defer func() {
		m.finishRegistration(server.Name, worker, false, resultErr)
		completion.cleanupErr = worker.cleanupErr
	}()
	if err := m.acquireCreateSlot(workerCtx, worker); err != nil {
		return nil, err
	}
	if _, err := matchingOAuthReplacement(m.db.WithContext(workerCtx), session); err != nil {
		return nil, err
	}

	// Only this claimed attempt can see or refresh these tokens until commit.
	tokens := mcpgoclient.NewMemoryTokenStore()
	if err := m.processOAuthAuthorizationCode(workerCtx, server, &input, tokens, session.CodeVerifier, state, code); err != nil {
		setOAuthCleanupError(worker, err)
		return nil, err
	}
	c, err := m.connectUpstreamOAuth(workerCtx, server, &input, tokens)
	if err != nil {
		setOAuthCleanupError(worker, err)
		return nil, err
	}
	if err := m.finishUpstreamRegistration(workerCtx, server, session, c, tokens, worker); err != nil {
		return nil, err
	}
	return server, nil
}

func oauthServerFromInput(input *types.RegisterServerInput, session *model.UpstreamOAuthPendingSession) (*model.McpServer, string, error) {
	server, err := createServerFromRegisterInput(input)
	if err != nil {
		return nil, "", err
	}
	if server.Name != session.ServerName || server.Transport != session.Transport {
		return nil, "", conflict("definition_mismatch")
	}
	if err := validateServerName(server.Name); err != nil {
		return nil, "", err
	}
	target, err := upstreamOAuthURL(server)
	return server, target, err
}

// processOAuthAuthorizationCode exchanges the callback code using the same
// attempt-local store that the verification connection will read.
func (m *MCPService) processOAuthAuthorizationCode(ctx context.Context, server *model.McpServer, input *types.RegisterServerInput, tokens mcpgotransport.TokenStore, codeVerifier, state, code string) error {
	c, err := m.connectUpstreamOAuth(ctx, server, input, tokens)
	if err == nil {
		if closeErr := c.Close(); closeErr != nil {
			return &ConnectionCleanupError{Err: closeErr}
		}
		return fmt.Errorf("unexpectedly initialized upstream server before OAuth token exchange")
	}
	handler, err := oauthAuthorizationHandler(err)
	if err != nil {
		return fmt.Errorf("failed to prepare upstream OAuth handler: %w", err)
	}
	handler.SetExpectedState(state)
	if err := handler.ProcessAuthorizationResponse(ctx, code, state, codeVerifier); err != nil {
		return fmt.Errorf("failed to exchange OAuth authorization code for token: %w", err)
	}
	return nil
}

// GetUpstreamOAuthToken retrieves the stored gateway-scoped upstream OAuth credentials
// metadata and tokens for a registered upstream MCP server.
func (m *MCPService) GetUpstreamOAuthToken(serverName string) (*model.UpstreamOAuthToken, error) {
	return getStoredUpstreamOAuthToken(m.db, serverName)
}

// GetUpstreamOAuthCredentialsForServer matches exported client metadata to the
// same registration snapshot that supplied the upstream configuration.
func (m *MCPService) GetUpstreamOAuthCredentialsForServer(ctx context.Context, server *model.McpServer) (*model.UpstreamOAuthToken, error) {
	return upstreamOAuthCredentialsForServer(ctx, m.db, server)
}

// getStoredUpstreamOAuthToken loads the stored upstream OAuth token record for a server.
func getStoredUpstreamOAuthToken(db *gorm.DB, serverName string) (*model.UpstreamOAuthToken, error) {
	var record model.UpstreamOAuthToken
	if err := db.Where("server_name = ?", serverName).First(&record).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, fmt.Errorf("upstream OAuth token not found: %w", apierrors.ErrNotFound)
		}
		return nil, err
	}
	return &record, nil
}

func (m *MCPService) deleteLegacyServerOAuthState(server *model.McpServer) error {
	return upstreamRegistrationTransaction(m.db, server.Name, func(tx *gorm.DB) error {
		// Promotion also takes the pending attempt before changing the server row.
		attempts := tx.Where("server_name = ?", server.Name)
		if err := consumeOAuthSessions(tx, attempts, OAuthSessionCancelled, time.Now()); err != nil {
			return err
		}

		row := tx.Unscoped().Where("id = ? AND name = ?", server.ID, server.Name)
		if !server.CreatedAt.IsZero() {
			row = row.Where("created_at = ?", server.CreatedAt)
		}
		deleted := row.Delete(&model.McpServer{})
		if deleted.Error != nil {
			return deleted.Error
		}
		if deleted.RowsAffected != 1 {
			return conflict("definition_mismatch")
		}

		// The deleted generation can also have an unusable pre-upgrade token
		// with no generation binding, which is safe to remove after this check.
		return tx.Unscoped().Where("server_name = ?", server.Name).
			Where("(server_id = ? AND server_created_at = ?) OR (server_id = 0 AND upstream_url = '')",
				server.ID, server.CreatedAt).
			Delete(&model.UpstreamOAuthToken{}).Error
	})
}
