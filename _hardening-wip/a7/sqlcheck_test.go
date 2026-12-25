package mcp

import (
	"context"
	"errors"
	"testing"

	protocol "github.com/mark3labs/mcp-go/mcp"
	"github.com/mcpjungle/mcpjungle/internal/model"
	"gorm.io/gorm"
)

func TestA7SQL(t *testing.T) {
	m, db := registrationService(t)
	t.Log(db.ToSQL(func(tx *gorm.DB) *gorm.DB {
		var b []string
		return tx.Model(&model.RegistrationLifecycle{}).Where("state <> ? OR fenced = ? OR cleanup_pending = ?", "ready", true, true).Where("name IN ?", []string{"a", "b"}).Pluck("name", &b)
	}))
	t.Log(db.ToSQL(func(tx *gorm.DB) *gorm.DB {
		var b []string
		return tx.Model(&model.RegistrationLifecycle{}).Where("state <> ? OR fenced = ? OR cleanup_pending = ?", "ready", true, true).Where("name IN ?", []string(nil)).Pluck("name", &b)
	}))
	t.Log(db.ToSQL(func(tx *gorm.DB) *gorm.DB {
		var b []model.Tool
		return m.visibleToolsQuery(tx).Where("server_id = ?", 3).Find(&b)
	}))
	var ddl []string
	db.Raw("select sql from sqlite_master where tbl_name in ('tools','mcp_servers','registration_lifecycles')").Scan(&ddl)
	for _, d := range ddl {
		t.Log(d)
	}
	var plan []struct{ Detail string }
	db.Raw("EXPLAIN QUERY PLAN SELECT * FROM `tools` WHERE server_id NOT IN (SELECT `server_id` FROM `registration_lifecycles` WHERE state <> 'ready' OR fenced = true OR cleanup_pending = true) AND server_id = 3 AND `tools`.`deleted_at` IS NULL").Scan(&plan)
	t.Log(plan)
	_ = errors.New
	_ = context.Background
	_ = protocol.Tool{}
}
