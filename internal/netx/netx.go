package netx

import (
	"context"
	"errors"
	"io/fs"
	"net"
	"net/http"
	"net/netip"
	"os"
	"strings"
	"syscall"

	"github.com/veynu/nodus"
	"github.com/veynu/nodus/lifecycle"
	"tailscale.com/net/netutil"
)

const wsaeconnrefused = syscall.Errno(10061)

func unixPath(addr string) (string, bool) {
	path, ok := strings.CutPrefix(addr, "unix:")
	path = strings.TrimPrefix(path, "//")

	return path, ok && path != ""
}

func IsUnix(addr string) bool {
	_, ok := unixPath(addr)

	return ok
}

func isStale(path string) bool {
	conn, err := net.Dial("unix", path)
	if err == nil {
		_ = conn.Close()

		return false
	}

	return errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, wsaeconnrefused)
}

func Listen(app *nodus.Context, addr string) (net.Listener, error) {
	network := "tcp"

	if path, ok := unixPath(addr); ok {
		if fi, err := os.Lstat(path); err == nil && fi.Mode().Type() == fs.ModeSocket && isStale(path) {
			_ = os.Remove(path)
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

func Transport(server string) (*http.Transport, string) {
	tr := netutil.NewDefaultTransport()

	path, ok := unixPath(server)
	if !ok {
		return tr, strings.TrimRight(server, "/")
	}

	tr.Proxy = nil
	tr.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
		return new(net.Dialer).DialContext(ctx, "unix", path)
	}

	return tr, "http://unix"
}

func ClientAddr(r *http.Request) string {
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
