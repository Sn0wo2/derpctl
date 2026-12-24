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

const wsaeconnrefused = syscall.Errno(10061)

func Listen(app *nodus.Context, addr string) (net.Listener, error) {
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

func Transport(server string) (*http.Transport, string) {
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
