package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"github.com/mark3labs/mcp-go/server"
	"github.com/mcpjungle/mcpjungle/internal/migrations"
	"github.com/mcpjungle/mcpjungle/internal/model"
	"github.com/mcpjungle/mcpjungle/internal/service/config"
	"github.com/mcpjungle/mcpjungle/internal/service/mcp"
	"github.com/mcpjungle/mcpjungle/internal/service/user"
	"github.com/mcpjungle/mcpjungle/internal/telemetry"
	"gorm.io/gorm"
)

// The other contract tests mount the handlers on their own router. This one uses the served routes.
func TestRegistrationContractRoutesRequireAdmin(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "gateway.db")), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	sql, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	defer sql.Close()
	sql.SetMaxOpenConns(1)
	if err = migrations.Migrate(db); err != nil {
		t.Fatal(err)
	}
	proxy, sse := server.NewMCPServer("fixture", "1"), server.NewMCPServer("sse", "1")
	service, err := mcp.NewMCPService(&mcp.ServiceConfig{DB: db, RegistrationSingleWriter: true, McpServerInitReqTimeout: 2, McpProxyServer: proxy, SseMcpProxyServer: sse, Metrics: telemetry.NewNoopCustomMetrics(), SessionManager: mcp.NewSessionManager(&mcp.SessionManagerConfig{DB: db, InitReqTimeoutSec: 2})})
	if err != nil {
		t.Fatal(err)
	}
	defer service.Shutdown()
	configuration, users := config.NewServerConfigService(db), user.NewUserService(db)
	if _, err = configuration.Init(model.ModeEnterprise); err != nil {
		t.Fatal(err)
	}
	admin, err := users.CreateAdminUser()
	if err != nil {
		t.Fatal(err)
	}
	standard, err := users.CreateUser(&model.User{Username: "standard"})
	if err != nil {
		t.Fatal(err)
	}
	s, err := NewServer(&ServerOptions{MCPProxyServer: proxy, SseMcpProxyServer: sse, MCPService: service, ConfigService: configuration, UserService: users, Metrics: telemetry.NewNoopCustomMetrics()})
	if err != nil {
		t.Fatal(err)
	}
	definition := `{"name":"absent","transport":"stdio","command":"/definitely/missing"}`
	request := func(method, path, body, token string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(method, V0ApiPathPrefix+path, strings.NewReader(body))
		if token != "" {
			r.Header.Set("Authorization", "Bearer "+token)
		}
		s.Router().ServeHTTP(w, r)
		return w
	}
	for _, route := range []struct{ method, path, body string }{
		{http.MethodGet, "/capabilities", ""},
		{http.MethodGet, "/registration-status", ""},
		{http.MethodPost, "/servers?registration_contract=1", definition},
		{http.MethodPost, "/servers/absent/resolve", `{"registration":` + definition + `}`},
	} {
		if w := request(route.method, route.path, route.body, ""); w.Code != http.StatusUnauthorized {
			t.Errorf("%s %s without a token: status %d", route.method, route.path, w.Code)
		}
		if w := request(route.method, route.path, route.body, standard.AccessToken); w.Code != http.StatusForbidden {
			t.Errorf("%s %s as a standard user: status %d", route.method, route.path, w.Code)
		}
	}
	var retired int64
	if err = db.Model(&model.RegistrationLifecycle{}).Count(&retired).Error; err != nil || retired != 0 {
		t.Fatalf("unauthorized requests changed %d lifecycle rows, err=%v", retired, err)
	}
	w := request(http.MethodGet, "/capabilities", "", admin.AccessToken)
	var capabilities map[string]float64
	if err = json.Unmarshal(w.Body.Bytes(), &capabilities); err != nil || w.Code != http.StatusOK || capabilities["registration_contract"] != 1 {
		t.Fatalf("admin capabilities: status %d body %s err=%v", w.Code, w.Body, err)
	}
	// Clients budget their waiting time with these values.
	if capabilities["registration_deadline_seconds"] != mcp.RegistrationDeadline.Seconds() || capabilities["registration_resolve_deadline_seconds"] != mcp.RegistrationResolveDeadline.Seconds() {
		t.Fatalf("advertised deadlines differ from the enforced ones: %s", w.Body)
	}
}
