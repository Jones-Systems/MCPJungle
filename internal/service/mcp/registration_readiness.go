package mcp

import (
	"context"
	"encoding/json"
	"fmt"

	protocol "github.com/mark3labs/mcp-go/mcp"
	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/pkg/apierrors"
	"gorm.io/datatypes"
	"gorm.io/gorm"
)

func managedToolModel(tool protocol.Tool) (model.Tool, error) {
	if tool.Name == "" {
		return model.Tool{}, fmt.Errorf("empty tool name")
	}
	schema := tool.RawInputSchema
	if schema == nil {
		var err error
		schema, err = json.Marshal(tool.InputSchema)
		if err != nil {
			return model.Tool{}, err
		}
	}
	var decoded protocol.ToolInputSchema
	if err := json.Unmarshal(schema, &decoded); err != nil {
		return model.Tool{}, err
	}
	annotations, err := json.Marshal(tool.Annotations)
	if err != nil {
		return model.Tool{}, err
	}
	definition, err := json.Marshal(tool)
	if err != nil {
		return model.Tool{}, err
	}
	return model.Tool{Name: tool.Name, Description: tool.Description, InputSchema: datatypes.JSON(schema), Annotations: annotations, Definition: definition, Enabled: true}, nil
}

// hiddenRegistrations selects the lifecycle rows whose tools must not be listed or called.
func (m *MCPService) hiddenRegistrations() *gorm.DB {
	return m.db.Model(&model.RegistrationLifecycle{}).Where("state <> ? OR fenced = ? OR cleanup_pending = ?", "ready", true, true)
}

func (m *MCPService) visibleToolsQuery(db *gorm.DB) *gorm.DB {
	if m.registration != nil && m.registration.storage {
		return db.Where("server_id NOT IN (?)", m.hiddenRegistrations().Select("server_id"))
	}
	return db
}
func (m *MCPService) registrationReady(ctx context.Context, name string) error {
	if m.registration == nil || !m.registration.storage {
		return nil
	}
	row, err := m.lifecycle(ctx, name)
	if err != nil {
		return err
	}
	if row != nil && (row.Fenced || row.CleanupPending || row.State != "ready") {
		return fmt.Errorf("registration is not ready: %w", apierrors.ErrNotFound)
	}
	return nil
}

// registrationToolFilter reads the readiness of all listed servers with one query. If that query fails,
// it hides every tool instead of exposing one that may be fenced.
func (m *MCPService) registrationToolFilter(ctx context.Context, tools []protocol.Tool) []protocol.Tool {
	visible := make([]protocol.Tool, 0, len(tools))
	hidden := map[string]bool{}
	if m.registration != nil && m.registration.storage {
		var servers, blocked []string
		for _, tool := range tools {
			name, _, ok := splitServerToolName(tool.Name)
			// Listings are sorted, so the tools of one server are adjacent.
			if ok && (len(servers) == 0 || servers[len(servers)-1] != name) {
				servers = append(servers, name)
			}
		}
		if err := m.hiddenRegistrations().WithContext(ctx).Where("name IN ?", servers).Pluck("name", &blocked).Error; err != nil {
			return visible
		}
		for _, name := range blocked {
			hidden[name] = true
		}
	}
	for _, tool := range tools {
		if name, _, ok := splitServerToolName(tool.Name); ok && !hidden[name] {
			visible = append(visible, tool)
		}
	}
	return visible
}

func decodeManagedToolDefinition(data []byte) (protocol.Tool, error) {
	var tool protocol.Tool
	if err := json.Unmarshal(data, &tool); err != nil {
		return protocol.Tool{}, err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return protocol.Tool{}, err
	}
	schema, ok := fields["inputSchema"]
	if !ok {
		return protocol.Tool{}, fmt.Errorf("tool input schema missing")
	}
	var object map[string]any
	if err := json.Unmarshal(schema, &object); err != nil || object == nil {
		return protocol.Tool{}, fmt.Errorf("tool input schema must be an object")
	}
	tool.InputSchema = protocol.ToolInputSchema{}
	tool.RawInputSchema = schema
	if schema, ok = fields["outputSchema"]; ok {
		if err := json.Unmarshal(schema, &object); err != nil || object == nil {
			return protocol.Tool{}, fmt.Errorf("tool output schema must be an object")
		}
		tool.OutputSchema = protocol.ToolOutputSchema{}
		tool.RawOutputSchema = schema
	}
	return tool, nil
}
