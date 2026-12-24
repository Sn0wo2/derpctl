package transport

import (
	"context"
	"errors"
	"io/fs"
	"net"
	"net/http"
	"os"
	"strings"
	"syscall"

	"github.com/veynu/nodus"
	"github.com/veynu/nodus/lifecycle"
	"tailscale.com/net/netutil"
)

type RoundTripperFunc func(*http.Request) (*http.Response, error)

func (f RoundTripperFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

const wsaeconnrefused = syscall.Errno(10061)

func UnixPath(addr string) string {
	if path, ok := strings.CutPrefix(addr, "unix:"); ok {
		return strings.TrimPrefix(path, "//")
	}

	return ""
}

func Listen(app *nodus.Context, addr string) (net.Listener, error) {
	network := "tcp"

	path := UnixPath(addr)
	if path != "" {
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

func Transport(server string) (*http.Transport, string) {
	tr := netutil.NewDefaultTransport()

	path := UnixPath(server)
	if path == "" {
		return tr, strings.TrimRight(server, "/")
	}

	tr.Proxy = nil
	tr.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
		return new(net.Dialer).DialContext(ctx, "unix", path)
	}

	return tr, "http://unix"
}
