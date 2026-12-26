package mcp

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/mcpjungle/mcpjungle/pkg/apierrors"
	"github.com/mcpjungle/mcpjungle/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestUpstreamURLPolicy(t *testing.T) {
	t.Setenv("MCPJUNGLE_BLOCK_PRIVATE_UPSTREAMS", "false")
	for _, raw := range []string{"http://169.254.169.254", "https://169.254.170.2:444/api", "http://[fd00:ec2::254]/", "http://[::ffff:169.254.169.254]", "file:///example", "https://:443/"} {
		require.ErrorIs(t, validateURL(raw), apierrors.ErrInvalidInput, raw)
	}
	require.NoError(t, validateURL("http://localhost:8080"))
	t.Setenv("MCPJUNGLE_BLOCK_PRIVATE_UPSTREAMS", "true")
	for _, raw := range []string{"http://localhost:8080", "http://127.0.0.1", "http://[::1]", "https://10.0.0.1", "http://[fd00::1]", "http://169.254.1.2"} {
		require.ErrorIs(t, validateURL(raw), apierrors.ErrInvalidInput, raw)
	}
	require.NoError(t, validateURL("https://example.org"))
}

func TestUpstreamTransportGuards(t *testing.T) {
	t.Setenv("MCPJUNGLE_BLOCK_PRIVATE_UPSTREAMS", "false")
	require.ErrorIs(t, checkUpstreamAddress(t.Context(), "tcp", "[fd00:ec2::254]:443", nil), apierrors.ErrInvalidInput)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "file:///invalid", http.StatusFound)
	}))
	defer upstream.Close()
	oauth := prepareOAuthConfig(&types.RegisterServerInput{}, nil)
	for _, client := range []*http.Client{upstreamHTTP, oauth.HTTPClient} {
		_, err := client.Get(upstream.URL)
		require.ErrorIs(t, err, apierrors.ErrInvalidInput)
	}
	t.Setenv("MCPJUNGLE_BLOCK_PRIVATE_UPSTREAMS", "true")
	require.ErrorIs(t, checkUpstreamAddress(t.Context(), "tcp", "127.0.0.1:8080", nil), apierrors.ErrInvalidInput)
}

func TestUpstreamOAuthEndpointPolicy(t *testing.T) {
	service, setup := newOAuthCapableService(t)
	t.Cleanup(setup.Cleanup)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/mcp" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.URL.Path == "/.well-known/oauth-protected-resource/mcp" {
			_ = json.NewEncoder(w).Encode(map[string][]string{"authorization_servers": {"http://" + r.Host}})
			return
		}
		_, _ = w.Write([]byte(`{"authorization_endpoint":"file:///invalid","token_endpoint":"https://example.org/token"}`))
	}))
	defer upstream.Close()
	input := &types.RegisterServerInput{Name: "sample", Transport: "streamable_http", URL: upstream.URL + "/mcp", OAuthRedirectURI: "http://localhost/callback", OAuthClientID: "fixture"}
	srv, err := createServerFromRegisterInput(input)
	require.NoError(t, err)
	err = service.RegisterMcpServerWithOAuthSupport(t.Context(), input, srv, false, "test")
	require.ErrorIs(t, err, apierrors.ErrInvalidInput)
}

func TestStdioEnvironment(t *testing.T) {
	ambient := []string{"PATH=/bin", "LANG=C", "LC_ALL=C", "XDG_CONFIG_HOME=path", "TZ=UTC", "MCPJUNGLE_INIT_TOKEN=ambient", "DATABASE_URL=ambient", "CLOUD_SECRET=ambient", "PATH_EXTRA=ambient"}
	explicit := []string{"CLOUD_SECRET=configured", "PATH=custom"}
	require.Equal(t, []string{"PATH=/bin", "LANG=C", "LC_ALL=C", "XDG_CONFIG_HOME=path", "TZ=UTC", "CLOUD_SECRET=configured", "PATH=custom"}, stdioEnvironment(ambient, explicit))
	require.NotNil(t, stdioEnvironment(nil, nil))
}
