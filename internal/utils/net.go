package utils

import (
	"context"
	"errors"
	"io/fs"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"strings"
	"syscall"

	"github.com/veynu/nodus"
	"github.com/veynu/nodus/lifecycle"
	"tailscale.com/net/netutil"
)

const wsaeconnrefused = syscall.Errno(10061)

type Net struct{}

func (Net) IsUnix(addr string) bool {
	path, ok := strings.CutPrefix(addr, "unix:")

	return ok && strings.TrimPrefix(path, "//") != ""
}

func (Net) Listen(app *nodus.Context, addr string) (net.Listener, error) {
	network := "tcp"
	path, ok := strings.CutPrefix(addr, "unix:")

	path = strings.TrimPrefix(path, "//")
	if ok && path != "" {
		if fi, err := os.Lstat(path); err == nil && fi.Mode().Type() == fs.ModeSocket {
			if conn, err := net.Dial("unix", path); err == nil {
				_ = conn.Close()
			} else if errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, wsaeconnrefused) {
				_ = os.Remove(path)
			}
		}

		network, addr = "unix", path
	}

	ln, err := net.Listen(network, addr)
	if err != nil {
		return nil, err
	}

	if _, err := app.Register(lifecycle.CloseFunc(func() error {
		if err := ln.Close(); !errors.Is(err, net.ErrClosed) {
			return err
		}

		return nil
	})); err != nil {
		return nil, errors.Join(err, ln.Close())
	}

	return ln, nil
}

func (Net) Transport(server string) (*http.Transport, string) {
	tr := netutil.NewDefaultTransport()
	path, ok := strings.CutPrefix(server, "unix:")

	path = strings.TrimPrefix(path, "//")
	if !ok || path == "" {
		return tr, strings.TrimRight(server, "/")
	}

	tr.Proxy = nil
	tr.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
		return new(net.Dialer).DialContext(ctx, "unix", path)
	}

	return tr, "http://unix"
}

func (Net) ValidHost(s string) bool {
	if _, err := netip.ParseAddr(s); err == nil {
		return true
	}

	if s == "" || len(s) > 253 {
		return false
	}

	for label := range strings.SplitSeq(strings.TrimSuffix(s, "."), ".") {
		if label == "" || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}

		for _, r := range label {
			if r != '-' && (r < '0' || r > '9') && (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') {
				return false
			}
		}
	}

	return true
}

func (Net) ValidAPIURL(s string) bool {
	if s == "" || (Net{}).IsUnix(s) {
		return true
	}

	u, err := url.Parse(s)

	return err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Host != ""
}

func (Net) ValidIP(s string, wantVersion func(netip.Addr) bool) bool {
	if s == "" || s == "none" {
		return true
	}

	addr, err := netip.ParseAddr(s)

	return err == nil && wantVersion(addr)
}

func (Net) ClientAddr(r *http.Request) string {
	var forwarded string

	if v := r.Header.Values("X-Forwarded-For"); len(v) > 0 {
		last := v[len(v)-1]
		forwarded = last[strings.LastIndexByte(last, ',')+1:]
	}

	peer, _, _ := net.SplitHostPort(r.RemoteAddr)
	for _, s := range []string{forwarded, r.Header.Get("X-Real-IP"), peer} {
		if ip, err := netip.ParseAddr(strings.TrimSpace(s)); err == nil {
			return ip.Unmap().String()
		}
	}

	return ""
}
