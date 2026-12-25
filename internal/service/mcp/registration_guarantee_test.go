package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/mark3labs/mcp-go/client"
	"github.com/mark3labs/mcp-go/client/transport"
	protocol "github.com/mark3labs/mcp-go/mcp"
	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/pkg/apierrors"
	"github.com/mcpjungle/mcpjungle/pkg/types"
)

// A failed worker must leave the evidence that a later process needs, not only in-memory state.
func TestRegistrationFailedWorkerIsRecordedDurably(t *testing.T) {
	cleanupErr := errors.New("fixture cleanup unproved")
	for _, tc := range []struct {
		name       string
		managed    bool
		cleanupErr error
	}{
		{name: "managed-discovery-failure", managed: true},
		{name: "managed-cleanup-failure", managed: true, cleanupErr: cleanupErr},
		{name: "legacy-cleanup-failure", cleanupErr: cleanupErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, db := registrationService(t)
			s, err := model.NewStdioServer(tc.name, "", "/fixture/backend", nil, nil, types.SessionModeStateless)
			if err != nil {
				t.Fatal(err)
			}
			input := registrationInputFor(t, s)
			definition, err := NormalizeRegistration(input)
			if err != nil {
				t.Fatal(err)
			}
			_, worker, err := m.beginRegistration(context.Background(), s.Name, definition, tc.managed)
			if err != nil {
				t.Fatal(err)
			}
			worker.cleanupErr = tc.cleanupErr
			m.finishRegistration(s.Name, worker, tc.managed, errors.New("fixture registration failure"))
			// The synthetic worker owns no process; drop its retained failure before service teardown.
			t.Cleanup(func() { delete(m.registration.workers, s.Name) })

			row, err := m.lifecycle(context.Background(), s.Name)
			if err != nil || row == nil || !row.Fenced || row.CleanupPending != (tc.cleanupErr != nil) {
				t.Fatalf("failed worker recorded %+v, err=%v", row, err)
			}
			assertRegistrationConflict(t, m.RegisterManagedMcpServer(context.Background(), input, s), "name_fenced")
			restarted := registrationServiceForDB(t, db)
			defer restarted.sessionManager.Shutdown()
			for _, service := range []*MCPService{m, restarted} {
				outcome, err := service.ResolveRegistration(context.Background(), s.Name, input)
				if tc.cleanupErr == nil && (err != nil || outcome != "absent") {
					t.Fatalf("drained failure has no terminal receipt: resolve=%s err=%v", outcome, err)
				}
				if tc.cleanupErr != nil && err == nil {
					t.Fatalf("unproved cleanup produced terminal receipt %q", outcome)
				}
			}
		})
	}
}

func TestRegistrationResolveAndDeleteCancelBlockedDiscovery(t *testing.T) {
	for _, operation := range []string{"resolve", "deregister"} {
		t.Run(operation, func(t *testing.T) {
			m, _ := registrationService(t)
			s, root := registrationFixture(t, "cancel-"+operation, map[string]string{"MCPJUNGLE_FIXTURE_BLOCK_LIST": "1"})
			input := registrationInputFor(t, s)
			finished := make(chan error, 1)
			go func() { finished <- m.RegisterManagedMcpServer(context.Background(), input, s) }()
			waitRegistrationFile(t, filepath.Join(root, "listing"))
			// Far below RegistrationDeadline, which also ends the worker and would hide a missing cancel.
			ctx, cancel := context.WithTimeout(context.Background(), RegistrationDeadline/3)
			defer cancel()
			if err := registrationSessionCleanupCall(m, ctx, input, operation); err != nil {
				t.Fatalf("blocked discovery was not cancelled: %v", err)
			}
			if err := <-finished; err == nil {
				t.Fatal("cancelled registration succeeded")
			}
		})
	}
}

func TestRegistrationRetiredServerRejectsToolAndServerToggles(t *testing.T) {
	m, db := registrationService(t)
	s := legacyCatalogRows(t, db)
	tool, err := managedToolModel(protocol.NewTool("catalog"))
	if err != nil {
		t.Fatal(err)
	}
	tool.ServerID = s.ID
	if err = db.Create(&tool).Error; err != nil {
		t.Fatal(err)
	}
	if err = db.Model(&tool).Update("enabled", false).Error; err != nil {
		t.Fatal(err)
	}
	if outcome, err := m.ResolveRegistration(context.Background(), s.Name, registrationInputFor(t, s)); err != nil || outcome != "present" {
		t.Fatalf("resolve=%s err=%v", outcome, err)
	}
	name := mergeServerToolNames(s.Name, tool.Name)
	m.SetToolAdditionCallback(func(added string) error {
		t.Errorf("retired tool %s was announced to tool groups", added)
		return nil
	})
	for operation, toggle := range map[string]func() error{
		"tool":         func() error { _, err := m.EnableTools(name); return err },
		"server-tools": func() error { _, err := m.EnableTools(s.Name); return err },
		"server":       func() error { return m.setMcpServerEnabled(s.Name, false) },
	} {
		if err := toggle(); !errors.Is(err, apierrors.ErrNotFound) {
			t.Errorf("%s toggle after terminal receipt: %v", operation, err)
		}
	}
	if m.mcpProxyServer.GetTool(name) != nil {
		t.Error("retired tool was published again")
	}
	if _, err := m.GetTool(name); !errors.Is(err, apierrors.ErrNotFound) {
		t.Errorf("retired tool remains readable: %v", err)
	}
	if _, found := m.GetToolInstance(name); found {
		t.Error("retired tool instance remains usable")
	}
}

type registrationPagesTransport struct {
	registrationFixtureTransport
	pages map[string]string
}

func (f *registrationPagesTransport) SendRequest(ctx context.Context, req transport.JSONRPCRequest) (*transport.JSONRPCResponse, error) {
	if req.Method != "tools/list" {
		return f.registrationFixtureTransport.SendRequest(ctx, req)
	}
	page, exists := f.pages[string(req.Params.(protocol.PaginatedParams).Cursor)]
	if !exists {
		return nil, fmt.Errorf("unexpected cursor in %+v", req.Params)
	}
	return &transport.JSONRPCResponse{JSONRPC: "2.0", ID: req.ID, Result: json.RawMessage(page)}, nil
}

func TestManagedDiscoveryReadsEveryToolsPage(t *testing.T) {
	first := `{"tools":[{"name":"a","inputSchema":{"type":"object"}}],"nextCursor":"more"}`
	for _, tc := range []struct {
		name, second string
		want         []string
	}{
		{name: "complete", second: `{"tools":[{"name":"b","inputSchema":{"type":"object"}}]}`, want: []string{"a", "b"}},
		{name: "repeated-cursor", second: first},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := client.NewClient(&registrationPagesTransport{pages: map[string]string{"": first, "more": tc.second}})
			request := protocol.InitializeRequest{}
			request.Params.ProtocolVersion = protocol.LATEST_PROTOCOL_VERSION
			if _, err := c.Initialize(context.Background(), request); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			tools, err := discoverManagedTools(ctx, c)
			if (err == nil) != (tc.want != nil) {
				t.Fatalf("tools=%v err=%v", toolNames(tools), err)
			}
			if tc.want != nil && fmt.Sprint(toolNames(tools)) != fmt.Sprint(tc.want) {
				t.Fatalf("tools=%v, want %v", toolNames(tools), tc.want)
			}
		})
	}
}
