package mcp

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/pkg/apierrors"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	OAuthSessionPending   = "pending"
	OAuthSessionCompleted = "completed"
	OAuthSessionFailed    = "failed"
	OAuthSessionExpired   = "expired"
	OAuthSessionCancelled = "cancelled"

	oauthSweepBatch      = 64
	oauthResultRetention = 10 * time.Minute
	oauthCleanupTimeout  = 5 * time.Second
)

var errOAuthSessionExpired = fmt.Errorf("upstream OAuth session expired: %w", apierrors.ErrInvalidInput)

// ErrUpstreamOAuthSessionCompleted reports that publication won the cancellation race.
var ErrUpstreamOAuthSessionCompleted = errors.New("upstream OAuth session already completed")

type oauthCompletion struct {
	cancel     context.CancelFunc
	done       chan struct{}
	cleanupErr error // read only after done is closed
}

func oauthSessionNotFound() error {
	return fmt.Errorf("upstream OAuth session not found: %w", apierrors.ErrNotFound)
}

func pendingOAuthSession(db *gorm.DB, match model.UpstreamOAuthPendingSession) (*model.UpstreamOAuthPendingSession, error) {
	var session model.UpstreamOAuthPendingSession
	err := db.Where(&match).Where("state <> ''").First(&session).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, oauthSessionNotFound()
	}
	return &session, err
}

// sweepUpstreamOAuthSessions bounds both queues. A live claim keeps its row
// through the callback deadline even if the browser authorization has expired.
func (m *MCPService) sweepUpstreamOAuthSessions(ctx context.Context, now time.Time) error {
	now = now.UTC()
	if err := m.expireOAuthSessions(ctx, now, model.UpstreamOAuthPendingSession{}, oauthSweepBatch); err != nil {
		return err
	}
	db := m.db.WithContext(ctx)
	var expired []string
	err := db.Model(&model.UpstreamOAuthSessionResult{}).Where("retain_until <= ?", now).
		Order("retain_until").Limit(oauthSweepBatch).Pluck("session_id", &expired).Error
	if err != nil || len(expired) == 0 {
		return err
	}
	return db.Where("session_id IN ? AND retain_until <= ?", expired, now).Delete(&model.UpstreamOAuthSessionResult{}).Error
}

func (m *MCPService) expireOAuthSessions(ctx context.Context, now time.Time, match model.UpstreamOAuthPendingSession, limit int) error {
	now = now.UTC()
	db := m.db.WithContext(ctx)
	const expired = "expires_at <= ? AND (claimed_until IS NULL OR claimed_until <= ?)"
	var ids []uint
	err := db.Unscoped().Model(&model.UpstreamOAuthPendingSession{}).Where(&match).Where(expired, now, now).
		Order("expires_at").Limit(limit).Pluck("id", &ids).Error
	if err != nil || len(ids) == 0 {
		return err
	}
	return db.Transaction(func(tx *gorm.DB) error {
		// Check expiry again in the delete so a callback that claimed a row
		// after the selection can still finish.
		attempts := tx.Where(&match).Where("id IN ?", ids).Where(expired, now, now)
		return consumeOAuthSessions(tx, attempts, OAuthSessionExpired, now)
	})
}

func consumeOAuthSessions(tx, attempts *gorm.DB, status string, now time.Time) error {
	var sessions []model.UpstreamOAuthPendingSession
	err := attempts.Unscoped().Clauses(clause.Returning{Columns: []clause.Column{
		{Name: "session_id"}, {Name: "server_name"}, {Name: "expires_at"}, {Name: "state"},
	}}).Delete(&sessions).Error
	if err != nil {
		return err
	}
	var results []model.UpstreamOAuthSessionResult
	for _, session := range sessions {
		retainUntil := now.Add(oauthResultRetention)
		if status == OAuthSessionExpired {
			retainUntil = session.ExpiresAt.Add(oauthResultRetention)
		}
		if session.State != "" && retainUntil.After(now) {
			results = append(results, oauthSessionResult(&session, status, retainUntil))
		}
	}
	if len(results) != 0 {
		return tx.Create(&results).Error
	}
	return nil
}

func oauthSessionResult(session *model.UpstreamOAuthPendingSession, status string, retainUntil time.Time) model.UpstreamOAuthSessionResult {
	return model.UpstreamOAuthSessionResult{
		SessionID: session.SessionID, ServerName: session.ServerName, Status: status,
		ExpiresAt: session.ExpiresAt, RetainUntil: retainUntil,
	}
}

func oauthAttempt(db *gorm.DB, session *model.UpstreamOAuthPendingSession) *gorm.DB {
	attempt := db.Unscoped().Model(&model.UpstreamOAuthPendingSession{}).
		Where("id = ? AND session_id = ? AND server_name = ? AND transport = ? AND upstream_url = ? AND replace_server_id = ?",
			session.ID, session.SessionID, session.ServerName, session.Transport, session.UpstreamURL, session.ReplaceServerID)
	if session.ReplaceServerCreatedAt != nil {
		return attempt.Where("replace_server_created_at = ?", *session.ReplaceServerCreatedAt)
	}
	return attempt.Where("replace_server_created_at IS NULL")
}

func consumeOAuthSession(tx *gorm.DB, attempt *gorm.DB, session *model.UpstreamOAuthPendingSession, status string, now time.Time) error {
	deleted := attempt.Delete(&model.UpstreamOAuthPendingSession{})
	if deleted.Error != nil {
		return deleted.Error
	}
	if deleted.RowsAffected != 1 {
		return conflict("oauth_session_unavailable")
	}
	result := oauthSessionResult(session, status, now.Add(oauthResultRetention))
	return tx.Create(&result).Error
}

func findOAuthSessionResult(db *gorm.DB, sessionID string, now time.Time) (*model.UpstreamOAuthSessionResult, error) {
	var result model.UpstreamOAuthSessionResult
	err := db.Where("session_id = ? AND retain_until > ?", sessionID, now.UTC()).First(&result).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, oauthSessionNotFound()
	}
	return &result, err
}

// GetUpstreamOAuthSessionStatus returns the pending or terminal browser status.
// Read pending first: any concurrent consumption visible to that read must
// already have committed the corresponding terminal result.
func (m *MCPService) GetUpstreamOAuthSessionStatus(ctx context.Context, sessionID string) (*model.UpstreamOAuthSessionResult, error) {
	if sessionID == "" {
		return nil, fmt.Errorf("session_id is required: %w", apierrors.ErrInvalidInput)
	}
	now := time.Now()
	if err := m.sweepUpstreamOAuthSessions(ctx, now); err != nil {
		return nil, err
	}
	match := model.UpstreamOAuthPendingSession{SessionID: sessionID}
	// This row may sit beyond the global sweep's current batch.
	if err := m.expireOAuthSessions(ctx, now, match, 1); err != nil {
		return nil, err
	}
	session, err := pendingOAuthSession(m.db.WithContext(ctx), match)
	if err == nil {
		result := oauthSessionResult(session, OAuthSessionPending, time.Time{})
		return &result, nil
	} else if !errors.Is(err, apierrors.ErrNotFound) {
		return nil, err
	}
	return findOAuthSessionResult(m.db.WithContext(ctx), sessionID, now)
}

// GetPendingUpstreamOAuthSessionByState resolves the provider callback state.
func (m *MCPService) GetPendingUpstreamOAuthSessionByState(ctx context.Context, state string) (*model.UpstreamOAuthPendingSession, error) {
	if state == "" {
		return nil, fmt.Errorf("state is required: %w", apierrors.ErrInvalidInput)
	}
	if err := m.sweepUpstreamOAuthSessions(ctx, time.Now()); err != nil {
		return nil, err
	}
	return pendingOAuthSession(m.db.WithContext(ctx), model.UpstreamOAuthPendingSession{State: state})
}

// FailUpstreamOAuthSession consumes a provider denial only if another callback
// has not already claimed the attempt.
func (m *MCPService) FailUpstreamOAuthSession(ctx context.Context, state string) error {
	session, err := m.GetPendingUpstreamOAuthSessionByState(ctx, state)
	if err != nil {
		return err
	}
	now := time.Now().UTC()
	if !session.ExpiresAt.After(now) {
		return m.expireOAuthSessions(ctx, now, model.UpstreamOAuthPendingSession{SessionID: session.SessionID}, 1)
	}
	return m.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		attempt := oauthAttempt(tx, session).Where("state = ? AND claimed_until IS NULL AND expires_at > ?", state, now)
		return consumeOAuthSession(tx, attempt, session, OAuthSessionFailed, now)
	})
}

// CancelUpstreamOAuthSession releases a browser attempt and keeps its outcome
// available to pollers. Repeated cancellation preserves any terminal result.
func (m *MCPService) CancelUpstreamOAuthSession(ctx context.Context, sessionID string) error {
	now := time.Now()
	err := m.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		attempt := tx.Where("session_id = ? AND state <> ''", sessionID)
		if err := consumeOAuthSessions(tx, attempt, OAuthSessionCancelled, now); err != nil {
			return err
		}
		result, err := findOAuthSessionResult(tx, sessionID, now)
		if errors.Is(err, apierrors.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if result.Status == OAuthSessionCompleted {
			return ErrUpstreamOAuthSessionCompleted
		}
		return nil
	})
	if err != nil {
		return err
	}
	// Cancel only after commit so the callback cannot record failure in place
	// of cancellation. A repeated DELETE also waits for any remaining cleanup.
	active, ok := m.oauthCompletions.Load(sessionID)
	if !ok {
		return nil
	}
	completion := active.(*oauthCompletion)
	completion.cancel()
	select {
	case <-completion.done:
		return completion.cleanupErr
	case <-ctx.Done():
		return ctx.Err()
	}
}
