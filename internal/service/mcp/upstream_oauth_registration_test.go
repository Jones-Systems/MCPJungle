package mcp

import (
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
	"github.com/mcpjungle/mcpjungle/internal/db"
	"github.com/mcpjungle/mcpjungle/internal/migrations"
	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/pkg/apierrors"
	"github.com/mcpjungle/mcpjungle/pkg/types"
	"github.com/stretchr/testify/require"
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
	upstream := newMockOAuthUpstream(t)
	input := oauthRegistrationInput(upstream.server.URL)
	original := newOAuthHTTPServerModel(t, "https://old.example/mcp")
	require.NoError(t, db.Create(original).Error)
	require.NoError(t, db.Create(&model.Tool{ServerID: original.ID, Name: "old-tool", InputSchema: []byte(`{"type":"object"}`)}).Error)
	oldToken := model.UpstreamOAuthToken{
		ServerName: original.Name, ServerID: original.ID, ServerCreatedAt: &original.CreatedAt,
		Transport: original.Transport, UpstreamURL: "https://old.example/mcp",
		ClientID: "old-client", AccessToken: "old-access", RefreshToken: "old-refresh",
	}
	require.NoError(t, db.Create(&oldToken).Error)
	oldConfig, err := storedUpstreamOAuthConfig(t.Context(), db, original)
	require.NoError(t, err)
	require.NotNil(t, oldConfig)
	service.sessionManager.sessions[original.Name] = &ManagedSession{ServerName: original.Name}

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
	require.ErrorIs(t, err, mcpgotransport.ErrUnauthorized)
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
	service := newTestLifecycleService(t, db)
	old := newOAuthHTTPServerModel(t, "https://old.example/mcp")
	require.NoError(t, db.Create(old).Error)
	createTestToolRecord(t, db, old, "old-tool", true)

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
	// Another gateway commits a replacement after this caller loaded the old row.
	service.SetToolDeletionCallback(func(...string) {
		require.NoError(t, db.Transaction(func(tx *gorm.DB) error {
			if err := tx.Unscoped().Delete(old).Error; err != nil {
				return err
			}
			if err := tx.Create(current).Error; err != nil {
				return err
			}
			if err := tx.Create(&token).Error; err != nil {
				return err
			}
			return tx.Create(&pending).Error
		}))
	})

	assertRegistrationConflict(t, service.DeregisterMcpServer(old.Name), "definition_mismatch")
	stored, err := service.GetMcpServer(current.Name)
	require.NoError(t, err)
	require.True(t, stored.CreatedAt.Equal(current.CreatedAt))
	credentials, err := service.GetUpstreamOAuthToken(current.Name)
	require.NoError(t, err)
	require.Equal(t, token.AccessToken, credentials.AccessToken)
	result, err := service.GetUpstreamOAuthSessionStatus(t.Context(), pending.SessionID)
	require.NoError(t, err)
	require.Equal(t, OAuthSessionPending, result.Status)

	service.SetToolDeletionCallback(func(...string) {})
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
	result, err := service.findOAuthSessionResult(t.Context(), terminal.SessionID, now)
	require.NoError(t, err)
	require.Equal(t, OAuthSessionFailed, result.Status)

	require.NoError(t, service.sweepUpstreamOAuthSessions(t.Context(), liveUntil))
	result, err = service.findOAuthSessionResult(t.Context(), claimed.SessionID, liveUntil)
	require.NoError(t, err)
	require.Equal(t, OAuthSessionExpired, result.Status)
	_, err = service.findOAuthSessionResult(t.Context(), terminal.SessionID, liveUntil)
	require.ErrorIs(t, err, apierrors.ErrNotFound)
}
