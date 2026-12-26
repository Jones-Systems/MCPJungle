package client

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestInitTokenIsOnlySentToConfiguredEndpoint(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/init" || r.Header.Get("Authorization") != "Bearer fixture" {
			t.Error("unexpected bootstrap request")
			w.WriteHeader(400)
			return
		}
		http.Redirect(w, r, "/other", http.StatusTemporaryRedirect)
	}))
	defer server.Close()
	client := NewClient(server.URL, "ordinary", server.Client())
	_, err := client.InitServerWithToken("fixture")
	require.ErrorContains(t, err, "307")
}
