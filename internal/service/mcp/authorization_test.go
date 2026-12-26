package mcp

import (
	"context"
	"testing"

	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/pkg/apierrors"
	"github.com/mcpjungle/mcpjungle/pkg/testhelpers"
	"github.com/stretchr/testify/require"
)

func TestServerCallAuthorization(t *testing.T) {
	setup := testhelpers.SetupTestDB(t)
	t.Cleanup(setup.Cleanup)
	db := setup.DB
	srv := createTestServer(t, db)
	resource := createTestResourceRecord(t, db, srv, "resource://sample", "example", true)
	service := newTestLifecycleService(t, db)
	enterprise := context.WithValue(t.Context(), "mode", model.ModeEnterprise)
	allowed := context.WithValue(enterprise, "client", &model.McpClient{AllowList: []byte(`["test-server"]`)})
	denied := context.WithValue(enterprise, "client", &model.McpClient{AllowList: []byte(`["other"]`)})
	require.NoError(t, authorizeServerCall(allowed, srv))
	require.NoError(t, authorizeServerCall(context.WithValue(enterprise, "user", &model.User{Username: "user"}), srv))

	assertDenied := func(ctx context.Context) {
		t.Helper()
		_, err := service.InvokeTool(ctx, "test-server__echo", nil)
		require.ErrorIs(t, err, apierrors.ErrForbidden)
		_, err = service.GetPromptWithArgs(ctx, "test-server__review", nil)
		require.ErrorIs(t, err, apierrors.ErrForbidden)
		_, err = service.ReadResource(ctx, resource.URI)
		require.ErrorIs(t, err, apierrors.ErrForbidden)
	}
	assertDenied(denied)
	assertDenied(enterprise)
	require.NoError(t, db.Model(srv).Update("enabled", false).Error)
	assertDenied(allowed)
	assertDenied(context.WithValue(t.Context(), "mode", model.ModeDev))
}
