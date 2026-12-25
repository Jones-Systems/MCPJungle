package mcp

import (
	"context"
	"errors"
	"reflect"
	"testing"

	protocol "github.com/mark3labs/mcp-go/mcp"
	"github.com/mcpjungle/mcpjungle/internal/model"
	"gorm.io/gorm"
)

func TestRegistrationToolFilterUsesOneQueryAndFailsClosed(t *testing.T) {
	m, db := registrationService(t)
	rows := []model.RegistrationLifecycle{
		{Name: "committed", Definition: "{}", State: "committed"},
		{Name: "fenced", Definition: "{}", State: "ready", Fenced: true},
		{Name: "pending", Definition: "{}", State: "ready", CleanupPending: true},
		{Name: "ready", Definition: "{}", State: "ready"},
	}
	if err := db.Create(&rows).Error; err != nil {
		t.Fatal(err)
	}
	var tools []protocol.Tool
	for _, name := range []string{"committed__a", "fenced__a", "legacy__a", "legacy__b", "pending__a", "ready__a", "ready__b", "uncanonical"} {
		tools = append(tools, protocol.NewTool(name))
	}
	queries := 0
	var injected error
	const callback = "fixture:readiness-queries"
	if err := db.Callback().Query().After("gorm:query").Register(callback, func(tx *gorm.DB) {
		queries++
		if injected != nil {
			_ = tx.AddError(injected)
		}
	}); err != nil {
		t.Fatal(err)
	}

	names := []string{}
	for _, tool := range m.registrationToolFilter(context.Background(), tools) {
		names = append(names, tool.Name)
	}
	if want := []string{"legacy__a", "legacy__b", "ready__a", "ready__b"}; !reflect.DeepEqual(names, want) {
		t.Errorf("visible tools = %v, want %v", names, want)
	}
	if queries != 1 {
		t.Errorf("listing 5 servers ran %d queries, want 1", queries)
	}

	injected = errors.New("database unavailable")
	if visible := m.registrationToolFilter(context.Background(), tools); len(visible) != 0 {
		t.Errorf("a failed readiness query exposed %d tools", len(visible))
	}
	injected = nil
}
