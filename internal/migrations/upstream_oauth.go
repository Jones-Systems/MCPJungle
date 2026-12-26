package migrations

import (
	"time"

	"github.com/mcpjungle/mcpjungle/internal/model"
	"gorm.io/gorm"
)

func normalizeSQLiteOAuthDeadlines(db *gorm.DB) error {
	// Both SQLite drivers bind UTC time.Time as a sortable local date and
	// clock with a +00:00 suffix. Decode old values to preserve their precision.
	const utc = "____-__-__ __:__:__%+00:00"
	const batchSize = 128
	return db.Transaction(func(tx *gorm.DB) error {
		var sessions []model.UpstreamOAuthPendingSession
		err := tx.Unscoped().Select("id", "expires_at", "claimed_until").
			Where("expires_at NOT LIKE ? OR claimed_until NOT LIKE ?", utc, utc).
			FindInBatches(&sessions, batchSize, func(batch *gorm.DB, _ int) error {
				for _, session := range sessions {
					var claimedUntil *time.Time
					if session.ClaimedUntil != nil {
						utcClaim := session.ClaimedUntil.UTC()
						claimedUntil = &utcClaim
					}
					if err := batch.Unscoped().Model(&session).UpdateColumns(map[string]any{
						"expires_at": session.ExpiresAt.UTC(), "claimed_until": claimedUntil,
					}).Error; err != nil {
						return err
					}
				}
				return nil
			}).Error
		if err != nil {
			return err
		}

		var results []model.UpstreamOAuthSessionResult
		return tx.Select("session_id", "retain_until").Where("retain_until NOT LIKE ?", utc).
			FindInBatches(&results, batchSize, func(batch *gorm.DB, _ int) error {
				for _, result := range results {
					if err := batch.Model(&result).UpdateColumn("retain_until", result.RetainUntil.UTC()).Error; err != nil {
						return err
					}
				}
				return nil
			}).Error
	})
}
