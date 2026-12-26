package mcp

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"log"
	"net"
	"net/url"
	"strings"
	"time"

	mcpgoclient "github.com/mark3labs/mcp-go/client"
	mcpgotransport "github.com/mark3labs/mcp-go/client/transport"
	protocol "github.com/mark3labs/mcp-go/mcp"
	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/pkg/apierrors"
	"github.com/mcpjungle/mcpjungle/pkg/types"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

func upstreamOAuthURL(server *model.McpServer) (string, error) {
	var rawURL string
	switch server.Transport {
	case types.TransportStreamableHTTP:
		conf, err := server.GetStreamableHTTPConfig()
		if err != nil {
			return "", err
		}
		rawURL = conf.URL
	case types.TransportSSE:
		conf, err := server.GetSSEConfig()
		if err != nil {
			return "", err
		}
		rawURL = conf.URL
	default:
		return "", fmt.Errorf("unsupported transport type for OAuth: %s", server.Transport)
	}
	if err := validateURL(rawURL); err != nil {
		return "", err
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return "", err
	}
	u.Scheme = strings.ToLower(u.Scheme)
	host, port := u.Hostname(), u.Port()
	// Host and default ports do not change the origin. Keep the escaped path
	// and raw query because an upstream can route on either one.
	if !strings.Contains(host, "%") {
		host = strings.ToLower(host)
	}
	switch {
	case port != "" && !(u.Scheme == "http" && port == "80") && !(u.Scheme == "https" && port == "443"):
		u.Host = net.JoinHostPort(host, port)
	case strings.Contains(host, ":"):
		u.Host = "[" + host + "]"
	default:
		u.Host = host
	}
	if u.Path == "" {
		u.Path = "/"
	}
	u.Fragment, u.RawFragment = "", ""
	return u.String(), nil
}

func registrationTargetURL(server *model.McpServer) (string, error) {
	if server.Transport == types.TransportStdio {
		return "", nil
	}
	return upstreamOAuthURL(server)
}

func (m *MCPService) registerUpstreamMcpServer(ctx context.Context, input *types.RegisterServerInput, server *model.McpServer, force bool, initiatedBy string) (resultErr error) {
	if err := validateServerName(server.Name); err != nil {
		return err
	}
	target, err := registrationTargetURL(server)
	if err != nil {
		return err
	}
	definition, _ := registrationDefinitionFromServer(server)
	ctx, worker, err := m.beginRegistration(ctx, server.Name, definition, false)
	if err != nil {
		return err
	}
	defer func() { m.finishRegistration(server.Name, worker, false, resultErr) }()
	session, err := m.reserveUpstreamOAuthName(ctx, server, target, force, initiatedBy)
	if err != nil {
		return err
	}
	defer func() {
		var pending *UpstreamOAuthAuthorizationPendingError
		if resultErr == nil || errors.As(resultErr, &pending) {
			return
		}
		m.releaseUpstreamOAuthName(ctx, session)
	}()
	if err := m.acquireCreateSlot(ctx, worker); err != nil {
		return err
	}
	c, err := m.createRegistrationConnection(ctx, server, false)
	if err != nil {
		if setOAuthCleanupError(worker, err) || target == "" || !errors.Is(err, mcpgotransport.ErrUnauthorized) {
			return err
		}
		err = m.bootstrapUpstreamOAuth(ctx, input, server, session, worker)
		setOAuthCleanupError(worker, err)
		return err
	}
	return m.finishUpstreamRegistration(ctx, server, session, c, nil, worker)
}

func (m *MCPService) releaseUpstreamOAuthName(ctx context.Context, session *model.UpstreamOAuthPendingSession) {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), oauthCleanupTimeout)
	defer cancel()
	if err := oauthAttempt(m.db.WithContext(cleanupCtx), session).Where("state = ''").
		Delete(&model.UpstreamOAuthPendingSession{}).Error; err != nil {
		log.Printf("[WARN] failed to release upstream registration name reservation: %v", err)
	}
}

func setOAuthCleanupError(worker *registrationWorker, err error) bool {
	var cleanup *ConnectionCleanupError
	if errors.As(err, &cleanup) {
		worker.cleanupErr = cleanup
		return true
	}
	return false
}

func upstreamRegistrationTransaction(db *gorm.DB, name string, update func(*gorm.DB) error) error {
	if db.Dialector.Name() != "postgres" {
		return db.Transaction(update)
	}

	// Reservation, promotion and deregistration share this key across gateways,
	// even when there is no pending row to lock.
	hash := fnv.New64a()
	_, _ = hash.Write([]byte("mcpjungle/upstream-registration/" + name))
	return db.Transaction(func(tx *gorm.DB) error {
		var locked bool
		if err := tx.Raw("SELECT pg_try_advisory_xact_lock(?)", int64(hash.Sum64())).Scan(&locked).Error; err != nil {
			return fmt.Errorf("failed to lock upstream registration name: %w", err)
		}
		if !locked {
			return conflict("registration_inflight")
		}
		return update(tx)
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
}

func (m *MCPService) reserveUpstreamOAuthName(ctx context.Context, server *model.McpServer, target string, force bool, initiatedBy string) (*model.UpstreamOAuthPendingSession, error) {
	now := time.Now().UTC()
	if err := m.sweepUpstreamOAuthSessions(ctx, now); err != nil {
		return nil, err
	}
	name := model.UpstreamOAuthPendingSession{ServerName: server.Name}
	if err := m.expireOAuthSessions(ctx, now, name, 1); err != nil {
		return nil, err
	}

	sessionID, err := generateOAuthSessionID()
	if err != nil {
		return nil, fmt.Errorf("failed to generate OAuth session ID: %w", err)
	}
	deadline, _ := ctx.Deadline()
	session := &model.UpstreamOAuthPendingSession{
		SessionID: sessionID, ServerName: server.Name, Transport: server.Transport, UpstreamURL: target,
		ServerInput: []byte("{}"), Force: force, InitiatedBy: initiatedBy, ExpiresAt: deadline,
	}
	err = upstreamRegistrationTransaction(m.db.WithContext(ctx), server.Name, func(tx *gorm.DB) error {
		// A competing publisher can consume its reservation while this insert
		// waits. Read the server only after the insert has acquired the name.
		insert := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(session)
		if insert.Error != nil {
			return insert.Error
		}
		if insert.RowsAffected != 1 {
			return conflict("registration_inflight")
		}
		existing, err := findUpstreamRegistration(tx, server.Name)
		if err != nil {
			return err
		}
		if existing != nil && !force {
			return conflict("name_exists")
		}
		if err := checkLegacyOAuthAttempts(tx, server.Name, now); err != nil {
			return err
		}
		if existing == nil {
			return nil
		}
		session.ReplaceServerID = existing.ID
		session.ReplaceServerCreatedAt = &existing.CreatedAt
		return tx.Model(session).Updates(map[string]any{
			"replace_server_id": existing.ID, "replace_server_created_at": existing.CreatedAt,
		}).Error
	})
	if err != nil {
		return nil, err
	}
	return session, nil
}

func checkLegacyOAuthAttempts(tx *gorm.DB, name string, now time.Time) error {
	var pending []model.UpstreamOAuthPendingSession
	if err := tx.Where("server_name = ? AND upstream_url = '' AND state <> ''", name).Find(&pending).Error; err != nil {
		return err
	}
	for _, attempt := range pending {
		if attempt.ClaimedUntil != nil {
			return conflict("registration_inflight")
		}
		var input types.RegisterServerInput
		if json.Unmarshal(attempt.ServerInput, &input) == nil {
			if _, _, err := oauthServerFromInput(&input, &attempt); err == nil {
				return conflict("registration_inflight")
			}
		}
		// Legacy rows with unusable registration input cannot be resumed.
		row := oauthAttempt(tx, &attempt).Where("claimed_until IS NULL")
		if err := consumeOAuthSession(tx, row, &attempt, OAuthSessionFailed, now); err != nil {
			return err
		}
	}
	return nil
}

func findUpstreamRegistration(db *gorm.DB, name string) (*model.McpServer, error) {
	var server model.McpServer
	err := db.Unscoped().Where("name = ?", name).First(&server).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	return &server, err
}

func matchingOAuthReplacement(db *gorm.DB, session *model.UpstreamOAuthPendingSession) (*model.McpServer, error) {
	server, err := findUpstreamRegistration(db, session.ServerName)
	if err != nil {
		return nil, err
	}
	if server == nil && session.ReplaceServerID == 0 {
		return nil, nil
	}
	if server != nil && session.Force && server.ID == session.ReplaceServerID &&
		session.ReplaceServerCreatedAt != nil && session.ReplaceServerCreatedAt.Equal(server.CreatedAt) {
		return server, nil
	}
	return nil, conflict("definition_mismatch")
}

func (m *MCPService) finishUpstreamRegistration(ctx context.Context, server *model.McpServer, session *model.UpstreamOAuthPendingSession, c *mcpgoclient.Client, tokens mcpgotransport.TokenStore, worker *registrationWorker) error {
	closer, stopClose := closeOnContext(ctx, c)
	defer stopClose()
	catalog, err := discoverUpstreamCatalog(ctx, server.Name, c)
	if closeErr := closer.close(); closeErr != nil {
		cleanup := &ConnectionCleanupError{Err: closeErr}
		worker.cleanupErr = cleanup
		return errors.Join(err, cleanup)
	}
	if err != nil {
		return err
	}
	target, err := registrationTargetURL(server)
	if err != nil {
		return err
	}
	if server.Name != session.ServerName || server.Transport != session.Transport || target != session.UpstreamURL {
		return conflict("definition_mismatch")
	}
	var credentials *model.UpstreamOAuthToken
	if tokens != nil {
		token, err := tokens.GetToken(ctx)
		if err != nil {
			return fmt.Errorf("failed to read verified OAuth token: %w", err)
		}
		credentials = &model.UpstreamOAuthToken{
			ServerName: session.ServerName, Transport: session.Transport, UpstreamURL: session.UpstreamURL,
			ClientID: session.ClientID, ClientSecret: session.ClientSecret, RedirectURI: session.RedirectURI, Scopes: session.Scopes,
			AccessToken: token.AccessToken, TokenType: token.TokenType, RefreshToken: token.RefreshToken,
			Scope: token.Scope, ExpiresAt: token.ExpiresAt,
		}
	}

	var previous *model.McpServer
	err = m.withRegistrationPublication(ctx, server.Name, func() error {
		var removed upstreamCatalogNames
		err := upstreamRegistrationTransaction(m.db.WithContext(ctx), server.Name, func(tx *gorm.DB) error {
			attempt := oauthAttempt(tx, session)
			now := time.Now().UTC()
			if credentials != nil {
				attempt = attempt.Where("state = ? AND claimed_until > ?", session.State, now)
				if err := consumeOAuthSession(tx, attempt, session, OAuthSessionCompleted, now); err != nil {
					return err
				}
			} else {
				result := attempt.Where("state = '' AND expires_at > ?", now).Delete(&model.UpstreamOAuthPendingSession{})
				if result.Error != nil {
					return result.Error
				}
				if result.RowsAffected != 1 {
					return conflict("oauth_session_unavailable")
				}
			}

			var err error
			previous, err = matchingOAuthReplacement(tx, session)
			if err != nil {
				return err
			}
			if previous != nil {
				removed, err = removeUpstreamCatalog(tx, previous)
				if err != nil {
					return err
				}
			}
			if err := tx.Unscoped().Where("server_name = ?", server.Name).Delete(&model.UpstreamOAuthToken{}).Error; err != nil {
				return err
			}
			server.Enabled = true
			if err := tx.Create(server).Error; err != nil {
				return err
			}
			if err := catalog.save(tx, server); err != nil {
				return err
			}
			if credentials != nil {
				credentials.ServerID = server.ID
				credentials.ServerCreatedAt = &server.CreatedAt
				return tx.Create(credentials).Error
			}
			return nil
		})
		if err != nil {
			return fmt.Errorf("failed to register upstream MCP server: %w", err)
		}
		if previous != nil {
			m.unpublishUpstreamCatalog(previous, removed)
		}
		m.publishUpstreamCatalog(server, catalog)
		return nil
	})
	if err != nil {
		return err
	}
	if previous != nil {
		// Keep this name's worker until retirement finishes, but let other
		// registrations create and publish while the upstream session closes.
		if worker.holdsCreateSlot {
			worker.holdsCreateSlot = false
			m.registration.createSlot <- struct{}{}
		}
		retireReplacedUpstreamSession(m.sessionManager, previous, func(name string) {
			m.sessionManager.CloseSession(name)
		})
	}
	return nil
}

type generationSessionCloser interface {
	CloseSessionForServer(serverName string, serverID uint, createdAt time.Time) error
}

func retireReplacedUpstreamSession(manager any, previous *model.McpServer, closeByName func(string)) {
	if closer, ok := manager.(generationSessionCloser); ok {
		if err := closer.CloseSessionForServer(previous.Name, previous.ID, previous.CreatedAt); err != nil {
			log.Printf("[WARN] failed to close replaced session for server %s: %v", previous.Name, err)
		}
		return
	}
	closeByName(previous.Name)
}

type upstreamCatalog struct {
	tools     []protocol.Tool
	prompts   []protocol.Prompt
	resources []protocol.Resource
}

func discoverUpstreamCatalog(ctx context.Context, name string, c *mcpgoclient.Client) (upstreamCatalog, error) {
	tools, err := discoverUpstreamTools(ctx, c)
	if err != nil {
		return upstreamCatalog{}, fmt.Errorf("failed to fetch tools from MCP server %s: %w", name, err)
	}
	catalog := upstreamCatalog{tools: tools}
	if c.GetServerCapabilities().Prompts != nil {
		prompts, err := c.ListPrompts(ctx, protocol.ListPromptsRequest{})
		if err != nil {
			log.Printf("[WARN] failed to fetch prompts from MCP server %s: %v", name, err)
		} else {
			catalog.prompts = prompts.Prompts
		}
	}
	if c.GetServerCapabilities().Resources != nil {
		resources, err := c.ListResources(ctx, protocol.ListResourcesRequest{})
		if err != nil {
			log.Printf("[WARN] failed to fetch resources from MCP server %s: %v", name, err)
		} else {
			catalog.resources = resources.Resources
		}
	}
	return catalog, nil
}

func discoverUpstreamTools(ctx context.Context, c *mcpgoclient.Client) ([]protocol.Tool, error) {
	var tools []protocol.Tool
	seenNames := make(map[string]struct{})
	seenCursors := make(map[protocol.Cursor]struct{})
	request := protocol.ListToolsRequest{}
	for {
		// Read the raw result so decoding preserves arbitrary JSON Schema keywords.
		response, err := c.GetTransport().SendRequest(ctx, mcpgotransport.JSONRPCRequest{
			JSONRPC: protocol.JSONRPC_VERSION,
			ID:      protocol.NewRequestId(fmt.Sprintf("upstream-tools-list-%d", len(seenCursors))),
			Method:  "tools/list",
			Params:  request.Params,
		})
		if err != nil {
			return nil, err
		}
		if response == nil {
			return nil, errors.New("missing tools/list response")
		}
		if response.Error != nil {
			return nil, response.Error.AsError()
		}
		var page struct {
			Tools      []json.RawMessage `json:"tools"`
			NextCursor protocol.Cursor   `json:"nextCursor"`
		}
		if err := json.Unmarshal(response.Result, &page); err != nil {
			return nil, err
		}
		if page.Tools == nil {
			return nil, errors.New("missing tools in tools/list result")
		}
		for _, definition := range page.Tools {
			tool, err := decodeManagedToolDefinition(definition)
			if err != nil {
				return nil, fmt.Errorf("invalid tool definition: %w", err)
			}
			if _, exists := seenNames[tool.Name]; exists {
				return nil, fmt.Errorf("duplicate tool name %q", tool.Name)
			}
			seenNames[tool.Name] = struct{}{}
			tools = append(tools, tool)
		}
		if page.NextCursor == "" {
			return tools, nil
		}
		if _, exists := seenCursors[page.NextCursor]; exists {
			return nil, errors.New("repeated tools/list cursor")
		}
		seenCursors[page.NextCursor] = struct{}{}
		request.Params.Cursor = page.NextCursor
	}
}

func (catalog *upstreamCatalog) save(tx *gorm.DB, server *model.McpServer) error {
	for _, tool := range catalog.tools {
		record, err := managedToolModel(tool)
		if err != nil {
			return err
		}
		record.ServerID = server.ID
		if err := tx.Create(&record).Error; err != nil {
			return err
		}
	}
	savedPrompts := catalog.prompts[:0]
	for _, prompt := range catalog.prompts {
		arguments, _ := json.Marshal(prompt.Arguments)
		record := &model.Prompt{
			ServerID: server.ID, Name: prompt.Name, Description: prompt.Description, Arguments: arguments,
		}
		if err := tx.Transaction(func(tx *gorm.DB) error { return tx.Create(record).Error }); err != nil {
			log.Printf("[WARN] failed to register prompt %s for MCP server %s: %v", prompt.Name, server.Name, err)
			continue
		}
		savedPrompts = append(savedPrompts, prompt)
	}
	catalog.prompts = savedPrompts
	savedResources := catalog.resources[:0]
	for _, resource := range catalog.resources {
		annotations, _ := json.Marshal(resource.Annotations)
		metadata, _ := json.Marshal(resource.Meta)
		record := &model.Resource{
			ServerID: server.ID, Name: resource.Name, Description: resource.Description, MIMEType: resource.MIMEType,
			URI: buildResourceURI(server.Name, resource.URI), OriginalURI: resource.URI, Annotations: annotations, Meta: metadata,
		}
		if err := tx.Transaction(func(tx *gorm.DB) error { return tx.Create(record).Error }); err != nil {
			log.Printf("[WARN] failed to register resource %s for MCP server %s: %v", resource.Name, server.Name, err)
			continue
		}
		savedResources = append(savedResources, resource)
	}
	catalog.resources = savedResources
	return nil
}

type upstreamCatalogNames struct {
	tools, prompts, resourceURIs []string
}

func (m *MCPService) removeLegacyRegistration(ctx context.Context, name string) error {
	var server *model.McpServer
	var removed upstreamCatalogNames
	err := upstreamRegistrationTransaction(m.db.WithContext(ctx), name, func(tx *gorm.DB) error {
		var err error
		server, err = findUpstreamRegistration(tx, name)
		if err != nil {
			return err
		}
		if server == nil || server.DeletedAt.Valid {
			return fmt.Errorf("MCP server %s not found: %w", name, apierrors.ErrNotFound)
		}

		// Promotion also takes the pending attempt before changing the server row.
		attempts := tx.Where("server_name = ?", name)
		if err := consumeOAuthSessions(tx, attempts, OAuthSessionCancelled, time.Now()); err != nil {
			return err
		}
		removed, err = removeUpstreamCatalog(tx, server)
		if err != nil {
			return err
		}

		// This name can also hold an unusable pre-upgrade token with no binding.
		return tx.Unscoped().Where("server_name = ?", name).
			Where("(server_id = ? AND server_created_at = ?) OR (server_id = 0 AND upstream_url = '')",
				server.ID, server.CreatedAt).
			Delete(&model.UpstreamOAuthToken{}).Error
	})
	if err != nil {
		return err
	}
	m.unpublishUpstreamCatalog(server, removed)
	return nil
}

func removeUpstreamCatalog(tx *gorm.DB, server *model.McpServer) (upstreamCatalogNames, error) {
	var removed upstreamCatalogNames
	for _, entity := range []struct {
		model  any
		column string
		names  *[]string
	}{
		{&model.Tool{}, "name", &removed.tools},
		{&model.Prompt{}, "name", &removed.prompts},
		{&model.Resource{}, "uri", &removed.resourceURIs},
	} {
		query := tx.Unscoped().Model(entity.model).Where("server_id = ?", server.ID)
		if err := query.Pluck(entity.column, entity.names).Error; err != nil {
			return removed, err
		}
		if err := tx.Unscoped().Where("server_id = ?", server.ID).Delete(entity.model).Error; err != nil {
			return removed, err
		}
	}
	deleted := tx.Unscoped().Where("name = ? AND created_at = ?", server.Name, server.CreatedAt).Delete(server)
	if deleted.Error != nil {
		return removed, deleted.Error
	}
	if deleted.RowsAffected != 1 {
		return removed, conflict("definition_mismatch")
	}
	return removed, nil
}

func (m *MCPService) unpublishUpstreamCatalog(server *model.McpServer, removed upstreamCatalogNames) {
	proxy := m.mcpProxyServer
	if server.Transport == types.TransportSSE {
		proxy = m.sseMcpProxyServer
	}
	for i, name := range removed.tools {
		removed.tools[i] = mergeServerToolNames(server.Name, name)
	}
	for i, name := range removed.prompts {
		removed.prompts[i] = mergeServerPromptNames(server.Name, name)
	}
	proxy.DeleteTools(removed.tools...)
	proxy.DeletePrompts(removed.prompts...)
	proxy.DeleteResources(removed.resourceURIs...)
	m.deleteToolInstances(removed.tools...)
	m.notifyToolDeletion(removed.tools...)
}

func (m *MCPService) publishUpstreamCatalog(server *model.McpServer, catalog upstreamCatalog) {
	proxy := m.mcpProxyServer
	if server.Transport == types.TransportSSE {
		proxy = m.sseMcpProxyServer
	}
	for _, tool := range catalog.tools {
		tool.Name = mergeServerToolNames(server.Name, tool.Name)
		proxy.AddTool(tool, m.MCPProxyToolCallHandler)
		m.addToolInstance(tool)
		m.notifyToolAddition(tool.Name)
	}
	for _, prompt := range catalog.prompts {
		prompt.Name = mergeServerPromptNames(server.Name, prompt.Name)
		proxy.AddPrompt(prompt, m.mcpProxyPromptHandler)
	}
	for _, resource := range catalog.resources {
		resource.URI = buildResourceURI(server.Name, resource.URI)
		resource.Name = mergeServerResourceNames(server.Name, resource.Name)
		proxy.AddResource(resource, m.mcpProxyResourceHandler)
	}
}
