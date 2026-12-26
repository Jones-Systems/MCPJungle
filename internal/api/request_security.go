package api

import (
	"fmt"
	"mime"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"
)

type requestPolicy struct {
	bindHost, bindPort string
	allowed            map[string]bool
	publicURL          string
}

func newRequestPolicy(opts *ServerOptions) (requestPolicy, error) {
	p := requestPolicy{bindHost: opts.BindHost, bindPort: opts.BindPort, allowed: make(map[string]bool)}
	for _, entry := range strings.Split(os.Getenv("MCPJUNGLE_ALLOWED_HOSTS"), ",") {
		host := strings.ToLower(strings.TrimSpace(entry))
		if host == "" {
			continue
		}
		if _, ok := parseAuthority(host); !ok {
			return p, fmt.Errorf("invalid authority in MCPJUNGLE_ALLOWED_HOSTS")
		}
		p.allowed[host] = true
	}
	if raw := os.Getenv("MCPJUNGLE_PUBLIC_URL"); raw != "" {
		base, ok := parseOrigin(strings.TrimSuffix(raw, "/"))
		if !ok {
			return p, fmt.Errorf("MCPJUNGLE_PUBLIC_URL must be an HTTP or HTTPS origin")
		}
		p.publicURL = base
	}
	return p, nil
}

// parseAuthority accepts a host and optional numeric port, without URL components.
func parseAuthority(raw string) (*url.URL, bool) {
	if raw == "" || strings.ContainsAny(raw, "/@?#%,\\") || strings.HasSuffix(raw, ":") {
		return nil, false
	}
	u, err := url.Parse("http://" + raw)
	if err != nil || u.Host != raw || u.Hostname() == "" {
		return nil, false
	}
	if port := u.Port(); port != "" {
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 {
			return nil, false
		}
	}
	if strings.ContainsAny(raw, "[]") || strings.Contains(u.Hostname(), ":") {
		addr, err := netip.ParseAddr(u.Hostname())
		if err != nil || !addr.Is6() || raw[0] != '[' {
			return nil, false
		}
	}
	return u, true
}

func parseOrigin(raw string) (string, bool) {
	scheme, host, ok := strings.Cut(strings.ToLower(raw), "://")
	if !ok || (scheme != "http" && scheme != "https") {
		return "", false
	}
	u, ok := parseAuthority(host)
	if !ok {
		return "", false
	}
	if (scheme == "http" && u.Port() == "80") || (scheme == "https" && u.Port() == "443") {
		host = strings.TrimSuffix(host, ":"+u.Port())
	}
	return scheme + "://" + host, true
}

func requestScheme(r *http.Request) string {
	if r.TLS != nil {
		return "https"
	}
	return "http"
}

// Callback destinations must be known even on an all-interface listener.
func (p requestPolicy) trustedAuthority(r *http.Request, callback bool) bool {
	host := strings.ToLower(r.Host)
	u, ok := parseAuthority(host)
	if !ok {
		return false
	}
	bindHost, port := p.bindHost, p.bindPort
	local, _ := r.Context().Value(http.LocalAddrContextKey).(*net.TCPAddr)
	if local != nil {
		if port == "" || port == "0" {
			port = strconv.Itoa(local.Port)
		}
		if bindHost == "" {
			bindHost = local.IP.String()
		}
	}
	loopback := strings.EqualFold(strings.TrimSuffix(bindHost, "."), "localhost") || net.ParseIP(strings.Trim(bindHost, "[]")).IsLoopback()
	if (!loopback && !callback) || p.allowed[host] {
		return true
	}
	name := u.Hostname()
	localName := name == "localhost" || name == "127.0.0.1" || name == "::1"
	bound := strings.EqualFold(name, bindHost) || (local != nil && local.IP.Equal(net.ParseIP(name)))
	if !localName && !p.allowed[name] && (loopback || !bound) {
		return false
	}
	requestPort := u.Port()
	if requestPort == "" {
		requestPort = "80"
		if r.TLS != nil {
			requestPort = "443"
		}
	}
	return requestPort == port
}

// Wrap the engine so the authority check also precedes automatic router redirects.
func (p requestPolicy) protect(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path
		protected := strings.HasPrefix(path, "/api/") || strings.HasPrefix(path, "/v0/") ||
			path == "/init" || path == "/mcp" || path == "/sse" || path == "/message"
		if !p.trustedAuthority(r, false) || (protected && !p.sameOriginRequest(r)) {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (p requestPolicy) sameOriginRequest(r *http.Request) bool {
	origins := r.Header.Values("Origin")
	sites := r.Header.Values("Sec-Fetch-Site")
	if len(origins) > 1 || len(sites) > 1 {
		return false
	}
	if len(sites) == 1 {
		switch strings.ToLower(strings.TrimSpace(sites[0])) {
		case "same-origin", "same-site", "none":
		case "cross-site":
			// Only the development callback uses a top-level provider return.
			// Never admit an authenticated API request through this exception.
			return r.Method == http.MethodGet && r.URL.Path == "/api/dashboard/oauth/callback" &&
				len(origins) == 0 && len(r.Header.Values("Authorization")) == 0 &&
				r.Header.Get("Sec-Fetch-Mode") == "navigate" &&
				r.Header.Get("Sec-Fetch-Dest") == "document" && r.URL.Query().Get("state") != ""
		default:
			return false
		}
	}
	if len(origins) == 0 {
		return true
	}
	origin, valid := parseOrigin(origins[0])
	if !valid {
		return false
	}
	expected, ok := parseOrigin(requestScheme(r) + "://" + r.Host)
	if ok && origin == expected {
		return true
	}
	// A configured HTTPS origin can terminate TLS before the gateway.
	secure, ok := parseOrigin("https://" + r.Host)
	return ok && origin == p.publicURL && origin == secure
}

// Apply only at routes that decode a JSON document, including managed registration.
func requireJSON(c *gin.Context) {
	media, _, err := mime.ParseMediaType(c.GetHeader("Content-Type"))
	if err != nil || media != "application/json" || len(c.Request.Header.Values("Content-Type")) != 1 {
		c.AbortWithStatusJSON(http.StatusUnsupportedMediaType, gin.H{"error": "Content-Type must be application/json"})
		return
	}
	c.Next()
}
