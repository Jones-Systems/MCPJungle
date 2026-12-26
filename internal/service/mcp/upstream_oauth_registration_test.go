package mcp

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	mcpgotransport "github.com/mark3labs/mcp-go/client/transport"
	protocol "github.com/mark3labs/mcp-go/mcp"
	mcpserver "github.com/mark3labs/mcp-go/server"
	"github.com/mcpjungle/mcpjungle/internal/db"
	"github.com/mcpjungle/mcpjungle/internal/migrations"
	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/pkg/apierrors"
	"github.com/mcpjungle/mcpjungle/pkg/types"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

func oauthRegistrationInput(upstream string) *types.RegisterServerInput {
	return &types.RegisterServerInput{
		Name: "todoist", Description: "OAuth upstream", Transport: string(types.TransportStreamableHTTP),
		URL: upstream + "/mcp", OAuthRedirectURI: "http://127.0.0.1:9999/oauth/callback",
	}
}

func startOAuthAttempt(t *testing.T, service *MCPService, input *types.RegisterServerInput, force bool) model.UpstreamOAuthPendingSession {
	t.Helper()
	server := newOAuthHTTPServerModel(t, input.URL)
	err := service.RegisterMcpServerWithOAuthSupport(t.Context(), input, server, force, "regression-test")
	var pending *UpstreamOAuthAuthorizationPendingError
	require.ErrorAs(t, err, &pending)
	var session model.UpstreamOAuthPendingSession
	require.NoError(t, service.db.Where("session_id = ?", pending.SessionID).First(&session).Error)
	return session
}

func blockOAuthRequest(path string, entered, release chan struct{}) func(http.Handler) http.Handler {
	var first sync.Once
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == path {
				first.Do(func() { close(entered) })
				select {
				case <-release:
				case <-r.Context().Done():
					return
				}
			}
			next.ServeHTTP(w, r)
		})
	}
}

func awaitOAuthRequest(t *testing.T, entered <-chan struct{}) {
	t.Helper()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for upstream OAuth request")
	}
}

func TestUpstreamRegistrationPreservesPaginatedToolDefinition(t *testing.T) {
	rich := protocol.Tool{
		Name:            "rich",
		Description:     "Tool with conditional inputs",
		RawInputSchema:  json.RawMessage(`{"type":"object","title":"Query","oneOf":[{"required":["id"]},{"required":["slug"]}],"patternProperties":{"^tag_":{"type":"string"}}}`),
		RawOutputSchema: json.RawMessage(`{"type":"object","title":"Status","properties":{"ok":{"type":"boolean"}},"required":["ok"]}`),
		Annotations:     protocol.ToolAnnotation{Title: "Rich tool"},
		Meta:            &protocol.Meta{AdditionalFields: map[string]any{"vendor": "extension"}},
	}
	handler := func(context.Context, protocol.CallToolRequest) (*protocol.CallToolResult, error) {
		return protocol.NewToolResultText("ok"), nil
	}
	upstream := mcpserver.NewMCPServer("catalog", "1", mcpserver.WithPaginationLimit(1))
	upstream.AddTool(protocol.NewTool("first"), handler)
	upstream.AddTool(rich, handler)
	streamable := httptest.NewServer(mcpserver.NewStreamableHTTPServer(upstream))
	t.Cleanup(streamable.Close)
	sse := mcpserver.NewTestServer(upstream)
	t.Cleanup(sse.Close)

	wantStored, err := json.Marshal(rich)
	require.NoError(t, err)
	for _, input := range []types.RegisterServerInput{
		{Name: "catalog", Transport: string(types.TransportStreamableHTTP), URL: streamable.URL},
		{Name: "catalog", Transport: string(types.TransportSSE), URL: sse.URL + "/sse"},
	} {
		t.Run(input.Transport, func(t *testing.T) {
			db := setupTestDBForServerLifecycle(t)
			pool, err := db.DB()
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, pool.Close()) })
			service := newTestLifecycleService(t, db)
			server, err := createServerFromRegisterInput(&input)
			require.NoError(t, err)
			require.NoError(t, service.RegisterMcpServerWithOAuthSupport(t.Context(), &input, server, false, ""))

			var stored model.Tool
			require.NoError(t, db.Take(&stored, "server_id = ? AND name = ?", server.ID, rich.Name).Error)
			require.JSONEq(t, string(rich.RawInputSchema), string(stored.InputSchema))
			require.JSONEq(t, string(wantStored), string(stored.Definition))

			canonical := rich
			canonical.Name = mergeServerToolNames(server.Name, rich.Name)
			wantPublished, err := json.Marshal(canonical)
			require.NoError(t, err)
			assertPublished := func(svc *MCPService) {
				t.Helper()
				proxy := svc.mcpProxyServer
				if server.Transport == types.TransportSSE {
					proxy = svc.sseMcpProxyServer
				}
				published := proxy.GetTool(canonical.Name)
				require.NotNil(t, published)
				got, err := json.Marshal(published.Tool)
				require.NoError(t, err)
				require.JSONEq(t, string(wantPublished), string(got))
			}
			assertPublished(service)
			assertPublished(newTestLifecycleService(t, db))
		})
	}
}

func TestUpstreamRegistrationRejectsDuplicateToolNames(t *testing.T) {
	service, _ := newOAuthCapableService(t)
	upstream := mcpserver.NewMCPServer("catalog", "1", mcpserver.WithToolFilter(func(_ context.Context, tools []protocol.Tool) []protocol.Tool {
		return append(tools, tools...)
	}))
	upstream.AddTool(protocol.NewTool("echo"), func(context.Context, protocol.CallToolRequest) (*protocol.CallToolResult, error) {
		return protocol.NewToolResultText("ok"), nil
	})
	streamable := httptest.NewServer(mcpserver.NewStreamableHTTPServer(upstream))
	t.Cleanup(streamable.Close)
	input := oauthRegistrationInput(streamable.URL)
	server := newOAuthHTTPServerModel(t, input.URL)

	err := service.RegisterMcpServerWithOAuthSupport(t.Context(), input, server, false, "")
	require.ErrorContains(t, err, `duplicate tool name "echo"`)
	_, err = service.GetMcpServer(server.Name)
	require.ErrorIs(t, err, apierrors.ErrNotFound)
}

func TestOAuthNameConflictsStopBeforeUpstreamIO(t *testing.T) {
	db := setupTestDBForServerLifecycle(t)
	require.NoError(t, db.AutoMigrate(&model.RegistrationLifecycle{}))
	service := newTestLifecycleService(t, db)
	var calls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusUnauthorized)
	}))
	t.Cleanup(upstream.Close)
	input := oauthRegistrationInput(upstream.URL)

	existing := newOAuthHTTPServerModel(t, "https://old.example/mcp")
	require.NoError(t, db.Create(existing).Error)
	replacement := newOAuthHTTPServerModel(t, input.URL)
	assertRegistrationConflict(t, service.RegisterMcpServerWithOAuthSupport(t.Context(), input, replacement, false, ""), "name_exists")
	require.NoError(t, db.Create(&model.RegistrationLifecycle{Name: input.Name, State: "retired", Fenced: true}).Error)
	assertRegistrationConflict(t, service.RegisterMcpServerWithOAuthSupport(t.Context(), input, replacement, true, ""), "name_fenced")
	require.Zero(t, calls.Load())
}

func TestOAuthNameReservationRechecksServerAfterConcurrentPublication(t *testing.T) {
	file := filepath.Join(t.TempDir(), "gateway.db")
	contender, err := db.NewDBConnection("", file)
	require.NoError(t, err)
	winner, err := db.NewDBConnection("", file)
	require.NoError(t, err)
	for _, handle := range []*gorm.DB{contender, winner} {
		pool, err := handle.DB()
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, pool.Close()) })
	}
	require.NoError(t, migrations.Migrate(contender))
	service := newTestLifecycleService(t, contender)
	var calls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusUnauthorized)
	}))
	t.Cleanup(upstream.Close)
	input := oauthRegistrationInput(upstream.URL)
	existing := newOAuthHTTPServerModel(t, "https://winner.example/mcp")
	require.NoError(t, contender.Callback().Create().Before("gorm:create").Register("test:concurrent_publication", func(tx *gorm.DB) {
		if _, ok := tx.Statement.Dest.(*model.UpstreamOAuthPendingSession); ok {
			_ = tx.AddError(winner.Create(existing).Error)
		}
	}))

	s := newOAuthHTTPServerModel(t, input.URL)
	assertRegistrationConflict(t, service.RegisterMcpServerWithOAuthSupport(t.Context(), input, s, false, ""), "name_exists")
	require.Zero(t, calls.Load())
	var reservations int64
	require.NoError(t, contender.Model(&model.UpstreamOAuthPendingSession{}).Count(&reservations).Error)
	require.Zero(t, reservations)
}

func TestUpstreamRegistrationPostgresNameLock(t *testing.T) {
	pool, err := setupTestDBForServerLifecycle(t).DB()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pool.Close()) })
	// Use the PostgreSQL dialect and a real transaction, replacing only the
	// advisory-lock execution so the ordinary suite needs no PostgreSQL server.
	postgresDB, err := gorm.Open(postgres.New(postgres.Config{Conn: pool}), &gorm.Config{})
	require.NoError(t, err)
	var lockedTx *sql.Tx
	var keys []int64
	lockAvailable := true
	var lockError error
	require.NoError(t, postgresDB.Callback().Row().Before("gorm:row").Register("test:advisory_lock", func(tx *gorm.DB) {
		require.IsType(t, (*sql.Tx)(nil), tx.Statement.ConnPool)
		lockedTx = tx.Statement.ConnPool.(*sql.Tx)
		require.Equal(t, "SELECT pg_try_advisory_xact_lock($1)", tx.Statement.SQL.String())
		require.Len(t, tx.Statement.Vars, 1)
		require.IsType(t, int64(0), tx.Statement.Vars[0])
		keys = append(keys, tx.Statement.Vars[0].(int64))
		if lockError != nil {
			_ = tx.AddError(lockError)
			return
		}
		tx.Statement.SQL.Reset()
		tx.Statement.SQL.WriteString("SELECT ?")
		tx.Statement.Vars = []any{lockAvailable}
	}))

	for _, name := range []string{"todoist", "unrelated", "todoist"} {
		lockedTx = nil
		require.NoError(t, upstreamRegistrationTransaction(postgresDB.WithContext(t.Context()), name, func(tx *gorm.DB) error {
			require.NotNil(t, lockedTx)
			require.Same(t, lockedTx, tx.Statement.ConnPool)
			return nil
		}))
	}
	require.Len(t, keys, 3)
	require.Equal(t, keys[0], keys[2])
	require.NotEqual(t, keys[0], keys[1])

	lockAvailable = false
	err = upstreamRegistrationTransaction(postgresDB.WithContext(t.Context()), "todoist", func(*gorm.DB) error {
		t.Fatal("registration ran despite a contended name lock")
		return nil
	})
	assertRegistrationConflict(t, err, "registration_inflight")

	lockError = errors.New("advisory lock failed")
	err = upstreamRegistrationTransaction(postgresDB.WithContext(t.Context()), "todoist", func(*gorm.DB) error {
		t.Fatal("registration ran without its name lock")
		return nil
	})
	require.ErrorIs(t, err, lockError)
}

type generationSessionCloseFunc func(string, uint, time.Time) error

func (close generationSessionCloseFunc) CloseSessionForServer(name string, id uint, createdAt time.Time) error {
	return close(name, id, createdAt)
}

func TestOAuthReplacementRetiresOnlyPreviousGeneration(t *testing.T) {
	previous := newOAuthHTTPServerModel(t, "https://old.example/mcp")
	previous.ID = 23
	previous.CreatedAt = time.Date(2026, time.December, 1, 9, 0, 0, 0, time.UTC)
	var calls int
	closer := generationSessionCloseFunc(func(name string, id uint, createdAt time.Time) error {
		calls++
		require.Equal(t, previous.Name, name)
		require.Equal(t, previous.ID, id)
		require.Equal(t, previous.CreatedAt, createdAt)
		return errors.New("generation close failed")
	})
	retireReplacedUpstreamSession(closer, previous, func(string) { t.Fatal("name-wide close ran") })
	require.Equal(t, 1, calls)
}

func TestOAuthDeregistrationRollsBackCatalogAndOAuthState(t *testing.T) {
	db := setupTestDBForServerLifecycle(t)
	server := newOAuthHTTPServerModel(t, "https://upstream.example/mcp")
	require.NoError(t, db.Create(server).Error)
	tool := createTestToolRecord(t, db, server, "echo", true)
	prompt := createTestPromptRecord(t, db, server, "review", true)
	resource := createTestResourceRecord(t, db, server, "resource://test/status", "status", true)
	token := &model.UpstreamOAuthToken{
		ServerName: server.Name, Transport: server.Transport, UpstreamURL: "https://upstream.example/mcp",
		ServerID: server.ID, ServerCreatedAt: &server.CreatedAt, AccessToken: "existing-token",
	}
	require.NoError(t, db.Create(token).Error)
	attempt := &model.UpstreamOAuthPendingSession{
		ServerName: server.Name, Transport: server.Transport, SessionID: "pending-attempt", State: "state",
		ServerInput: []byte(`{}`), ExpiresAt: time.Now().Add(time.Hour),
	}
	require.NoError(t, db.Create(attempt).Error)
	service := newTestLifecycleService(t, db)
	toolName := mergeServerToolNames(server.Name, tool.Name)
	require.NotNil(t, service.mcpProxyServer.GetTool(toolName))

	injected := errors.New("token deletion failed")
	require.NoError(t, db.Callback().Delete().Before("gorm:delete").Register("test:fail_token_deletion", func(tx *gorm.DB) {
		if _, ok := tx.Statement.Dest.(*model.UpstreamOAuthToken); ok {
			_ = tx.AddError(injected)
		}
	}))
	require.ErrorIs(t, service.DeregisterMcpServerContext(t.Context(), server.Name), injected)
	for _, row := range []any{server, tool, prompt, resource, token, attempt} {
		require.NoError(t, db.First(row).Error, "deregistration should preserve %T on rollback", row)
	}
	status, err := service.GetUpstreamOAuthSessionStatus(t.Context(), attempt.SessionID)
	require.NoError(t, err)
	require.Equal(t, OAuthSessionPending, status.Status)
	require.NotNil(t, service.mcpProxyServer.GetTool(toolName))
	_, tracked := service.GetToolInstance(toolName)
	require.True(t, tracked)
}

func TestRuntimeRejectsUnboundLegacyOAuthCredentials(t *testing.T) {
	db := setupTestDBForServerLifecycle(t)
	service := newTestLifecycleService(t, db)
	var calls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusUnauthorized)
	}))
	t.Cleanup(upstream.Close)
	server := newOAuthHTTPServerModel(t, upstream.URL+"/mcp")
	require.NoError(t, db.Create(server).Error)
	require.NoError(t, db.Create(&model.UpstreamOAuthToken{
		ServerName: server.Name, Transport: server.Transport, AccessToken: "legacy-token",
	}).Error)

	_, err := service.getSession(t.Context(), server)
	require.ErrorIs(t, err, apierrors.ErrUpstreamOAuthRequired)
	require.ErrorContains(t, err, "--force")
	require.Zero(t, calls.Load())
	credentials, err := service.GetUpstreamOAuthCredentialsForServer(t.Context(), server)
	require.NoError(t, err)
	require.Nil(t, credentials)
}

func TestOAuthNameRemainsReservedFromDiscoveryThroughCallback(t *testing.T) {
	service, setup := newOAuthCapableService(t)
	db, err := setup.DB.DB()
	require.NoError(t, err)
	db.SetMaxOpenConns(1)
	other := newTestLifecycleService(t, setup.DB)
	entered, release := make(chan struct{}), make(chan struct{})
	upstream := newMockOAuthUpstream(t, blockOAuthRequest("/register", entered, release))
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	input := oauthRegistrationInput(upstream.server.URL)
	server := newOAuthHTTPServerModel(t, input.URL)

	done := make(chan error, 1)
	go func() { done <- service.RegisterMcpServerWithOAuthSupport(t.Context(), input, server, false, "") }()
	awaitOAuthRequest(t, entered)
	var contenderCalls atomic.Int32
	contender := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		contenderCalls.Add(1)
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer contender.Close()
	contenderInput := oauthRegistrationInput(contender.URL)
	contenderServer := newOAuthHTTPServerModel(t, contenderInput.URL)
	assertRegistrationConflict(t, other.RegisterMcpServerWithOAuthSupport(t.Context(), contenderInput, contenderServer, true, ""), "registration_inflight")
	unblock()
	var pending *UpstreamOAuthAuthorizationPendingError
	require.ErrorAs(t, <-done, &pending)
	assertRegistrationConflict(t, other.RegisterMcpServerWithOAuthSupport(t.Context(), contenderInput, contenderServer, true, ""), "registration_inflight")
	stdio, err := model.NewStdioServer(input.Name, "local contender", "unused-command", nil, nil, types.SessionModeStateless)
	require.NoError(t, err)
	assertRegistrationConflict(t, other.RegisterMcpServerWithOAuthSupport(t.Context(), nil, stdio, false, ""), "registration_inflight")
	require.Zero(t, contenderCalls.Load())

	var sessions []model.UpstreamOAuthPendingSession
	require.NoError(t, setup.DB.Find(&sessions).Error)
	require.Len(t, sessions, 1)
	require.Equal(t, pending.SessionID, sessions[0].SessionID)
	require.Equal(t, input.URL, sessions[0].UpstreamURL)
}

func TestOAuthPromotionRollsBackServerCatalogAndLiveCredentials(t *testing.T) {
	db := setupTestDBForServerLifecycle(t)
	service := newTestLifecycleService(t, db)
	oldUpstream := newMockOAuthUpstream(t)
	oldURL := oldUpstream.server.URL + "/mcp"
	upstream := newMockOAuthUpstream(t)
	input := oauthRegistrationInput(upstream.server.URL)
	original := newOAuthHTTPServerModel(t, oldURL)
	original.SessionMode = types.SessionModeStateful
	require.NoError(t, db.Create(original).Error)
	require.NoError(t, db.Create(&model.Tool{ServerID: original.ID, Name: "old-tool", InputSchema: []byte(`{"type":"object"}`)}).Error)
	oldToken := model.UpstreamOAuthToken{
		ServerName: original.Name, ServerID: original.ID, ServerCreatedAt: &original.CreatedAt,
		Transport: original.Transport, UpstreamURL: oldURL,
		ClientID: "old-client", AccessToken: oldUpstream.accessToken, TokenType: "Bearer", RefreshToken: "old-refresh",
		ExpiresAt: time.Now().Add(time.Hour),
	}
	require.NoError(t, db.Create(&oldToken).Error)
	oldConfig, err := storedUpstreamOAuthConfig(t.Context(), db, original)
	require.NoError(t, err)
	require.NotNil(t, oldConfig)
	_, err = service.sessionManager.GetOrCreateSession(t.Context(), original)
	require.NoError(t, err)

	attempt := startOAuthAttempt(t, service, input, true)
	injected := errors.New("test token persistence failure")
	const callback = "test:fail_oauth_promotion"
	require.NoError(t, db.Callback().Create().Before("gorm:create").Register(callback, func(db *gorm.DB) {
		if _, ok := db.Statement.Dest.(*model.UpstreamOAuthToken); ok {
			_ = db.AddError(injected)
		}
	}))
	_, err = service.CompleteUpstreamOAuthSession(t.Context(), attempt.SessionID, "code", attempt.State)
	require.ErrorIs(t, err, injected)
	require.NoError(t, db.Callback().Create().Remove(callback))
	require.True(t, service.sessionManager.HasSession(original.Name), "a failed promotion must preserve the live session")

	current, err := service.GetMcpServer(original.Name)
	require.NoError(t, err)
	require.Equal(t, original.ID, current.ID)
	_, err = service.GetTool("todoist__old-tool")
	require.NoError(t, err)
	_, err = service.GetTool("todoist__echo")
	require.ErrorIs(t, err, apierrors.ErrNotFound)
	token, err := service.GetUpstreamOAuthToken(original.Name)
	require.NoError(t, err)
	require.Equal(t, oldToken.ID, token.ID)
	require.Equal(t, oldToken.ClientID, token.ClientID)
	require.Equal(t, oldToken.AccessToken, token.AccessToken)
	result, err := service.GetUpstreamOAuthSessionStatus(t.Context(), attempt.SessionID)
	require.NoError(t, err)
	require.Equal(t, OAuthSessionFailed, result.Status)

	attempt = startOAuthAttempt(t, service, input, true)
	replaced, err := service.CompleteUpstreamOAuthSession(t.Context(), attempt.SessionID, "code", attempt.State)
	require.NoError(t, err)
	require.False(t, service.sessionManager.HasSession(original.Name), "a committed replacement must retire the former session")
	require.False(t, original.CreatedAt.Equal(replaced.CreatedAt))
	token, err = service.GetUpstreamOAuthToken(original.Name)
	require.NoError(t, err)
	require.Equal(t, replaced.ID, token.ServerID)
	require.Equal(t, input.URL, token.UpstreamURL)
	require.Equal(t, upstream.accessToken, token.AccessToken)
	_, err = oldConfig.TokenStore.GetToken(t.Context())
	require.ErrorIs(t, err, mcpgotransport.ErrNoToken)
	require.ErrorIs(t, oldConfig.TokenStore.SaveToken(t.Context(), &mcpgotransport.Token{AccessToken: "late-refresh"}), mcpgotransport.ErrNoToken)
	staleConfig, err := storedUpstreamOAuthConfig(t.Context(), db, original)
	require.NoError(t, err)
	require.Nil(t, staleConfig)
}

func TestOAuthPromotionAllowsUnrelatedRegistrationDuringSessionClose(t *testing.T) {
	service, setup := newOAuthCapableService(t)
	pool, err := setup.DB.DB()
	require.NoError(t, err)
	pool.SetMaxOpenConns(1)
	entered, release := make(chan struct{}), make(chan struct{})
	var blockClose atomic.Bool
	oldUpstream := newMockOAuthUpstream(t, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodDelete && blockClose.Load() {
				close(entered)
				<-release
			}
			next.ServeHTTP(w, r)
		})
	})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	old := startOAuthAttempt(t, service, oauthRegistrationInput(oldUpstream.server.URL), false)
	registered, err := service.CompleteUpstreamOAuthSession(t.Context(), old.SessionID, "code", old.State)
	require.NoError(t, err)
	_, err = service.sessionManager.GetOrCreateSession(t.Context(), registered)
	require.NoError(t, err)
	blockClose.Store(true)

	replacementUpstream := newMockOAuthUpstream(t)
	replacement := startOAuthAttempt(t, service, oauthRegistrationInput(replacementUpstream.server.URL), true)
	done := make(chan error, 1)
	go func() {
		_, err := service.CompleteUpstreamOAuthSession(t.Context(), replacement.SessionID, "code", replacement.State)
		done <- err
	}()
	awaitOAuthRequest(t, entered)

	upstream := newUpstreamStreamableHTTPServer(t, mcpserver.NewMCPServer("unrelated", "1.0", mcpserver.WithToolCapabilities(false)))
	defer upstream.Close()
	input := oauthRegistrationInput(upstream.URL)
	input.Name = "unrelated"
	server := newOAuthHTTPServerModel(t, input.URL)
	server.Name = input.Name
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	registerErr := service.RegisterMcpServerWithOAuthSupport(ctx, input, server, false, "")
	unblock()
	require.NoError(t, <-done)
	require.NoError(t, registerErr, "the unrelated server should publish while the old session is closing")
	_, err = service.GetMcpServer(input.Name)
	require.NoError(t, err)
}

func TestOAuthAttemptRejectsChangedUpstreamBeforeExchange(t *testing.T) {
	service, setup := newOAuthCapableService(t)
	upstream := newMockOAuthUpstream(t)
	attempt := startOAuthAttempt(t, service, oauthRegistrationInput(upstream.server.URL), false)
	var requests atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer other.Close()
	altered, err := json.Marshal(oauthRegistrationInput(other.URL))
	require.NoError(t, err)
	require.NoError(t, setup.DB.Model(&attempt).Update("server_input", string(altered)).Error)

	_, err = service.CompleteUpstreamOAuthSession(t.Context(), attempt.SessionID, "code", attempt.State)
	assertRegistrationConflict(t, err, "definition_mismatch")
	require.Zero(t, requests.Load())
	_, err = service.GetUpstreamOAuthToken(attempt.ServerName)
	require.ErrorIs(t, err, apierrors.ErrNotFound)
}

func TestRuntimeRequiresReauthorizationForUnboundOAuthCredentials(t *testing.T) {
	service, setup := newOAuthCapableService(t)
	const legacyToken = "unbound-access-token"
	var legacySends atomic.Int32
	upstream := newMockOAuthUpstream(t, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") == "Bearer "+legacyToken {
				legacySends.Add(1)
			}
			next.ServeHTTP(w, r)
		})
	})
	input := oauthRegistrationInput(upstream.server.URL)
	server := newOAuthHTTPServerModel(t, input.URL)
	require.NoError(t, setup.DB.Create(server).Error)
	require.NoError(t, setup.DB.Create(&model.UpstreamOAuthToken{
		ServerName: server.Name, Transport: server.Transport, ClientID: "legacy-client",
		AccessToken: legacyToken, TokenType: "Bearer", ExpiresAt: time.Now().Add(time.Hour),
	}).Error)

	_, err := service.getSession(t.Context(), server)
	require.Zero(t, legacySends.Load())
	require.ErrorIs(t, err, apierrors.ErrUpstreamOAuthRequired)
	credentials, err := service.GetUpstreamOAuthCredentialsForServer(t.Context(), server)
	require.NoError(t, err)
	require.Nil(t, credentials)

	attempt := startOAuthAttempt(t, service, input, true)
	current, err := service.CompleteUpstreamOAuthSession(t.Context(), attempt.SessionID, "code", attempt.State)
	require.NoError(t, err)
	session, err := service.getSession(t.Context(), current)
	require.NoError(t, err)
	session.closeIfApplicable()
	require.Zero(t, legacySends.Load())
}

func TestStaleDeregistrationPreservesReplacementOAuthState(t *testing.T) {
	db := setupTestDBForServerLifecycle(t)
	old := newOAuthHTTPServerModel(t, "https://old.example/mcp")
	require.NoError(t, db.Create(old).Error)

	current := newOAuthHTTPServerModel(t, "https://new.example/mcp")
	current.ID = old.ID
	current.CreatedAt = old.CreatedAt.Add(time.Second)
	token := model.UpstreamOAuthToken{
		ServerName: current.Name, ServerID: current.ID, ServerCreatedAt: &current.CreatedAt,
		Transport: current.Transport, UpstreamURL: "https://new.example/mcp", AccessToken: "replacement-token",
	}
	pending := model.UpstreamOAuthPendingSession{
		SessionID: "replacement-attempt", ServerName: current.Name, Transport: current.Transport,
		UpstreamURL: "https://next.example/mcp", State: "replacement-state", ServerInput: []byte("{}"),
		ReplaceServerID: current.ID, ReplaceServerCreatedAt: &current.CreatedAt, Force: true,
		ExpiresAt: time.Now().Add(time.Minute),
	}
	require.NoError(t, db.Unscoped().Delete(old).Error)
	require.NoError(t, db.Create(current).Error)
	require.NoError(t, db.Create(&token).Error)
	require.NoError(t, db.Create(&pending).Error)
	tool := createTestToolRecord(t, db, current, "replacement-tool", true)
	service := newTestLifecycleService(t, db)

	// Give deregistration the stale snapshot at the generation check while its
	// delete still runs against the replacement rows.
	const callback = "test:stale_deregistration_read"
	require.NoError(t, db.Callback().Query().After("gorm:query").Register(callback, func(tx *gorm.DB) {
		if server, ok := tx.Statement.Dest.(*model.McpServer); ok && server.Name == old.Name {
			server.CreatedAt = old.CreatedAt
		}
	}))
	err := service.DeregisterMcpServer(old.Name)
	require.NoError(t, db.Callback().Query().Remove(callback))
	assertRegistrationConflict(t, err, "definition_mismatch")
	stored, err := service.GetMcpServer(current.Name)
	require.NoError(t, err)
	require.True(t, stored.CreatedAt.Equal(current.CreatedAt))
	credentials, err := service.GetUpstreamOAuthToken(current.Name)
	require.NoError(t, err)
	require.Equal(t, token.AccessToken, credentials.AccessToken)
	result, err := service.GetUpstreamOAuthSessionStatus(t.Context(), pending.SessionID)
	require.NoError(t, err)
	require.Equal(t, OAuthSessionPending, result.Status)
	require.NoError(t, db.First(tool).Error)
	require.NotNil(t, service.mcpProxyServer.GetTool(mergeServerToolNames(current.Name, tool.Name)))

	require.NoError(t, service.DeregisterMcpServer(current.Name))
	_, err = service.GetUpstreamOAuthToken(current.Name)
	require.ErrorIs(t, err, apierrors.ErrNotFound)
	result, err = service.GetUpstreamOAuthSessionStatus(t.Context(), pending.SessionID)
	require.NoError(t, err)
	require.Equal(t, OAuthSessionCancelled, result.Status)
}

func TestOAuthCallbackClaimSurvivesExpiryAndConcurrentDenial(t *testing.T) {
	service, setup := newOAuthCapableService(t)
	db, err := setup.DB.DB()
	require.NoError(t, err)
	db.SetMaxOpenConns(1)
	other := newTestLifecycleService(t, setup.DB)
	entered, release := make(chan struct{}), make(chan struct{})
	upstream := newMockOAuthUpstream(t, blockOAuthRequest("/token", entered, release))
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	publishing, publishRelease := make(chan struct{}), make(chan struct{})
	finishPublication := sync.OnceFunc(func() { close(publishRelease) })
	defer finishPublication()
	service.SetToolAdditionCallback(func(string) error {
		close(publishing)
		<-publishRelease
		return nil
	})
	attempt := startOAuthAttempt(t, service, oauthRegistrationInput(upstream.server.URL), false)
	sent := make(chan error, 1)
	go func() {
		_, err := service.CompleteUpstreamOAuthSession(t.Context(), attempt.SessionID, "code", attempt.State)
		sent <- err
	}()
	awaitOAuthRequest(t, entered)
	_, err = other.CompleteUpstreamOAuthSession(t.Context(), attempt.SessionID, "duplicate", attempt.State)
	assertRegistrationConflict(t, err, "oauth_session_unavailable")
	assertRegistrationConflict(t, other.FailUpstreamOAuthSession(t.Context(), attempt.State), "oauth_session_unavailable")
	require.NoError(t, setup.DB.Model(&attempt).Update("expires_at", time.Now().UTC().Add(-time.Minute)).Error)
	pending, err := other.GetUpstreamOAuthSessionStatus(t.Context(), attempt.SessionID)
	require.NoError(t, err)
	require.Equal(t, OAuthSessionPending, pending.Status)
	_, err = service.GetUpstreamOAuthToken(attempt.ServerName)
	require.ErrorIs(t, err, apierrors.ErrNotFound)
	unblock()
	awaitOAuthRequest(t, publishing)

	completed, err := other.GetUpstreamOAuthSessionStatus(t.Context(), attempt.SessionID)
	require.NoError(t, err)
	require.Equal(t, OAuthSessionCompleted, completed.Status)
	require.ErrorIs(t, service.CancelUpstreamOAuthSession(t.Context(), attempt.SessionID), ErrUpstreamOAuthSessionCompleted)
	var count int64
	require.NoError(t, setup.DB.Unscoped().Model(&attempt).Where("session_id = ?", attempt.SessionID).Count(&count).Error)
	require.Zero(t, count)
	finishPublication()
	require.NoError(t, <-sent)
}

func TestOAuthExpirySweepsBoundedBatches(t *testing.T) {
	service, setup := newOAuthCapableService(t)
	now := time.Now().UTC()
	var pending []model.UpstreamOAuthPendingSession
	var terminal []model.UpstreamOAuthSessionResult
	for i := 0; i < oauthSweepBatch+3; i++ {
		pending = append(pending, model.UpstreamOAuthPendingSession{
			SessionID: fmt.Sprintf("pending-%d", i), ServerName: "todoist",
			Transport: types.TransportStreamableHTTP, ServerInput: []byte("{}"),
			State: "state", ExpiresAt: now.Add(-time.Duration(oauthSweepBatch+3-i) * time.Second),
		})
		terminal = append(terminal, oauthSessionResult(&pending[i], OAuthSessionFailed, now.Add(-time.Minute)))
		terminal[i].SessionID = fmt.Sprintf("terminal-%d", i)
	}
	require.NoError(t, setup.DB.Create(&pending).Error)
	require.NoError(t, setup.DB.Create(&terminal).Error)
	require.NoError(t, service.sweepUpstreamOAuthSessions(t.Context(), now))

	var survivors []string
	require.NoError(t, setup.DB.Unscoped().Model(&model.UpstreamOAuthPendingSession{}).
		Order("expires_at").Pluck("session_id", &survivors).Error)
	require.Equal(t, []string{pending[oauthSweepBatch].SessionID, pending[oauthSweepBatch+1].SessionID, pending[oauthSweepBatch+2].SessionID}, survivors)
	var stale int64
	require.NoError(t, setup.DB.Model(&model.UpstreamOAuthSessionResult{}).Where("retain_until <= ?", now).Count(&stale).Error)
	require.EqualValues(t, 3, stale)

	result, err := service.GetUpstreamOAuthSessionStatus(t.Context(), pending[0].SessionID)
	require.NoError(t, err)
	require.Equal(t, OAuthSessionExpired, result.Status)
	require.NoError(t, setup.DB.Model(&model.UpstreamOAuthSessionResult{}).Where("retain_until <= ?", now).Count(&stale).Error)
	require.Zero(t, stale)
}

func TestOAuthCancellationPreventsClaimedCallbackFromPublishing(t *testing.T) {
	service, setup := newOAuthCapableService(t)
	pool, err := setup.DB.DB()
	require.NoError(t, err)
	pool.SetMaxOpenConns(1)
	other := newTestLifecycleService(t, setup.DB)
	entered, release := make(chan struct{}), make(chan struct{})
	upstream := newMockOAuthUpstream(t, blockOAuthRequest("/token", entered, release))
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	attempt := startOAuthAttempt(t, service, oauthRegistrationInput(upstream.server.URL), false)
	done := make(chan error, 1)
	go func() {
		_, err := service.CompleteUpstreamOAuthSession(t.Context(), attempt.SessionID, "code", attempt.State)
		done <- err
	}()
	awaitOAuthRequest(t, entered)
	require.NoError(t, other.CancelUpstreamOAuthSession(t.Context(), attempt.SessionID))
	unblock()
	assertRegistrationConflict(t, <-done, "oauth_session_unavailable")
	result, err := other.GetUpstreamOAuthSessionStatus(t.Context(), attempt.SessionID)
	require.NoError(t, err)
	require.Equal(t, OAuthSessionCancelled, result.Status)
	_, err = other.GetMcpServer(attempt.ServerName)
	require.ErrorIs(t, err, apierrors.ErrNotFound)
	_, err = other.GetUpstreamOAuthToken(attempt.ServerName)
	require.ErrorIs(t, err, apierrors.ErrNotFound)
}

func TestOAuthCancellationWaitsForLocalCallbackToReleaseName(t *testing.T) {
	service, setup := newOAuthCapableService(t)
	pool, err := setup.DB.DB()
	require.NoError(t, err)
	pool.SetMaxOpenConns(1)
	entered, tokenCancelled := make(chan struct{}), make(chan struct{})
	upstream := newMockOAuthUpstream(t, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/token" {
				if err := r.ParseForm(); err != nil {
					http.Error(w, "invalid token request", http.StatusBadRequest)
					return
				}
				close(entered)
				<-r.Context().Done()
				close(tokenCancelled)
				return
			}
			next.ServeHTTP(w, r)
		})
	})
	input := oauthRegistrationInput(upstream.server.URL)
	attempt := startOAuthAttempt(t, service, input, false)
	callbackCtx, cancelCallback := context.WithCancel(t.Context())
	defer cancelCallback()
	callbackDone := make(chan error, 1)
	go func() {
		_, err := service.CompleteUpstreamOAuthSession(callbackCtx, attempt.SessionID, "code", attempt.State)
		callbackDone <- err
	}()
	awaitOAuthRequest(t, entered)

	// Keep finishRegistration from releasing the name until the DELETE has cancelled the callback.
	require.NoError(t, service.registration.lock(t.Context()))
	unlock := sync.OnceFunc(service.registration.unlock)
	defer unlock()
	cancelCtx, stopWaiting := context.WithTimeout(t.Context(), 5*time.Second)
	defer stopWaiting()
	cancelDone := make(chan error, 1)
	go func() { cancelDone <- service.CancelUpstreamOAuthSession(cancelCtx, attempt.SessionID) }()
	select {
	case <-tokenCancelled:
	case err := <-cancelDone:
		t.Fatalf("cancellation returned before the callback was cancelled: %v", err)
	case <-cancelCtx.Done():
		t.Fatal("the callback's token request was not cancelled")
	}
	select {
	case err := <-cancelDone:
		t.Fatalf("cancellation returned while the callback still held the name: %v", err)
	default:
	}
	stopWaiting()
	require.ErrorIs(t, <-cancelDone, context.Canceled)

	unlock()
	require.NoError(t, service.CancelUpstreamOAuthSession(t.Context(), attempt.SessionID))
	retry := startOAuthAttempt(t, service, input, false)
	require.NotEqual(t, attempt.SessionID, retry.SessionID)
	require.Error(t, <-callbackDone)
	result, err := service.GetUpstreamOAuthSessionStatus(t.Context(), attempt.SessionID)
	require.NoError(t, err)
	require.Equal(t, OAuthSessionCancelled, result.Status)
}

func TestSQLiteOAuthDeadlinesSurviveDSTFallbackAcrossUpgrade(t *testing.T) {
	service, setup := newOAuthCapableService(t)
	// The later instant sorts first if SQLite compares these local clock times.
	now := time.Date(2026, 11, 1, 1, 58, 0, 0, time.FixedZone("EDT", -4*3600))
	liveUntil := time.Date(2026, 11, 1, 1, 5, 0, 0, time.FixedZone("EST", -5*3600))
	require.True(t, liveUntil.After(now))

	legacy := model.UpstreamOAuthPendingSession{
		SessionID: "legacy-live", ServerName: "legacy", Transport: types.TransportStreamableHTTP,
		ServerInput: []byte("{}"), State: "legacy-state", ExpiresAt: liveUntil,
	}
	require.NoError(t, setup.DB.Create(&legacy).Error)
	// Write the old storage format directly, bypassing the UTC model hook.
	require.NoError(t, setup.DB.Model(&legacy).UpdateColumn("expires_at", liveUntil).Error)
	claimed := model.UpstreamOAuthPendingSession{
		SessionID: "legacy-claimed", ServerName: "claimed", Transport: types.TransportStreamableHTTP,
		ServerInput: []byte("{}"), State: "claimed-state", ExpiresAt: now.Add(-time.Minute),
	}
	require.NoError(t, setup.DB.Create(&claimed).Error)
	require.NoError(t, setup.DB.Model(&claimed).UpdateColumns(map[string]any{
		"expires_at": now.Add(-time.Minute), "claimed_until": liveUntil,
	}).Error)
	terminal := oauthSessionResult(&legacy, OAuthSessionFailed, liveUntil)
	terminal.SessionID = "legacy-terminal"
	require.NoError(t, setup.DB.Create(&terminal).Error)
	require.NoError(t, setup.DB.Model(&terminal).UpdateColumn("retain_until", liveUntil).Error)

	require.NoError(t, migrations.Migrate(setup.DB))
	fresh := model.UpstreamOAuthPendingSession{
		SessionID: "fresh-live", ServerName: "fresh", Transport: types.TransportStreamableHTTP,
		ServerInput: []byte("{}"), State: "fresh-state", ExpiresAt: liveUntil,
	}
	require.NoError(t, setup.DB.Create(&fresh).Error)
	require.NoError(t, service.sweepUpstreamOAuthSessions(t.Context(), now))

	for _, attempt := range []model.UpstreamOAuthPendingSession{legacy, claimed, fresh} {
		_, err := pendingOAuthSession(setup.DB, model.UpstreamOAuthPendingSession{SessionID: attempt.SessionID})
		require.NoErrorf(t, err, "attempt %s is still live", attempt.SessionID)
	}
	db := setup.DB.WithContext(t.Context())
	result, err := findOAuthSessionResult(db, terminal.SessionID, now)
	require.NoError(t, err)
	require.Equal(t, OAuthSessionFailed, result.Status)

	require.NoError(t, service.sweepUpstreamOAuthSessions(t.Context(), liveUntil))
	result, err = findOAuthSessionResult(db, claimed.SessionID, liveUntil)
	require.NoError(t, err)
	require.Equal(t, OAuthSessionExpired, result.Status)
	_, err = findOAuthSessionResult(db, terminal.SessionID, liveUntil)
	require.ErrorIs(t, err, apierrors.ErrNotFound)
}
