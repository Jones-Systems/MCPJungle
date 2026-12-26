package mcp

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/mcpjungle/mcpjungle/pkg/apierrors"
)

func blockPrivateUpstreams() bool {
	block, _ := strconv.ParseBool(os.Getenv("MCPJUNGLE_BLOCK_PRIVATE_UPSTREAMS"))
	return block
}

func blockedAddress(ip netip.Addr, blockPrivate bool) bool {
	ip = ip.Unmap().WithZone("")
	switch ip.String() {
	case "169.254.169.254", "169.254.170.2", "fd00:ec2::254":
		return true
	}
	return blockPrivate && (ip.IsPrivate() || !ip.IsGlobalUnicast())
}

func validateURL(raw string) error {
	return validateEndpoint(raw, blockPrivateUpstreams())
}

func validateEndpoint(raw string, blockPrivate bool) error {
	u, err := url.Parse(raw)
	if err != nil || u.User != nil || u.Hostname() == "" || (u.Scheme != "https" && u.Scheme != "http") {
		return fmt.Errorf("invalid url: expected an HTTP or HTTPS endpoint: %w", apierrors.ErrInvalidInput)
	}
	host := strings.TrimSuffix(u.Hostname(), ".")
	ip, err := netip.ParseAddr(host)
	if (err == nil && blockedAddress(ip, blockPrivate)) || (blockPrivate && strings.EqualFold(host, "localhost")) {
		return fmt.Errorf("upstream address is not allowed: %w", apierrors.ErrInvalidInput)
	}
	return nil
}

// Check each resolved address immediately before connecting, including after DNS
// changes. A proxy would resolve the destination outside this check.
func checkUpstreamAddress(_ context.Context, _, address string, _ syscall.RawConn) error {
	addr, err := netip.ParseAddrPort(address)
	if err != nil || blockedAddress(addr.Addr(), blockPrivateUpstreams()) {
		return fmt.Errorf("upstream address is not allowed: %w", apierrors.ErrInvalidInput)
	}
	return nil
}

type upstreamTransport struct{ *http.Transport }

func (t upstreamTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	// Applies to redirects and endpoints obtained from OAuth and SSE discovery too.
	if err := validateURL(req.URL.String()); err != nil {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, err
	}
	return t.Transport.RoundTrip(req)
}

func newUpstreamTransport() upstreamTransport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.Proxy = nil
	dialer := &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second, ControlContext: checkUpstreamAddress}
	t.DialContext = dialer.DialContext
	return upstreamTransport{t}
}

var upstreamHTTP = &http.Client{Transport: newUpstreamTransport()}
var upstreamOAuthHTTP = &http.Client{Transport: upstreamHTTP.Transport, Timeout: 30 * time.Second}
