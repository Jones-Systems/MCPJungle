package mcp

import (
	"testing"

	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/pkg/types"
)

func probeModel(t *testing.T, in *types.RegisterServerInput) *model.McpServer {
	s, err := model.NewStdioServer(in.Name, in.Description, in.Command, in.Args, in.Env, types.SessionMode(in.SessionMode))
	if err != nil {
		t.Fatal(err)
	}
	return s
}
