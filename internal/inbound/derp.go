package inbound

import (
	"bufio"
	"context"
	"crypto/rand"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"runtime/debug"
	"strings"
	"time"

	"github.com/Sn0wo2/caelum"
	"github.com/Sn0wo2/derpctl/internal/transport"
	"github.com/coder/websocket"
	"github.com/labstack/echo/v5"
	"tailscale.com/derp"
	"tailscale.com/derp/derpserver"
	"tailscale.com/net/netutil"
	"tailscale.com/net/wsconn"
)

type DebugWriter struct{}

func (DebugWriter) Write(p []byte) (int, error) {
	_ = caelum.Debug(strings.TrimSpace(string(p)))

	return len(p), nil
}

func (s *Server) ServeDERP(c *echo.Context) error {
	r, rw := c.Request(), c.Response()

	upgrade := strings.ToLower(r.Header.Get("Upgrade"))
	if upgrade == "websocket" && strings.Contains(r.Header.Get("Sec-WebSocket-Protocol"), "derp") {
		s.ServeWebSocket(rw, r)

		return nil
	}

	if upgrade != "websocket" && upgrade != "derp" {
		http.Error(rw, "DERP requires connection upgrade", http.StatusUpgradeRequired)

		return nil
	}

	nc, brw, err := http.NewResponseController(rw).Hijack()
	if err != nil {
		_ = caelum.Warn("hijack failed", caelum.Err(err))

		http.Error(rw, "HTTP does not support general TCP support", http.StatusInternalServerError)

		return nil
	}

	if r.Header.Get(derp.FastStartHeader) != "1" {
		_ = nc.SetWriteDeadline(time.Now().Add(10 * time.Second))
		if _, err := fmt.Fprintf(nc, "HTTP/1.1 101 Switching Protocols\r\n"+
			"Upgrade: DERP\r\n"+
			"Connection: Upgrade\r\n"+
			"Derp-Version: %v\r\n"+
			"Derp-Public-Key: %s\r\n\r\n",
			derp.ProtocolVersion, s.derp.PublicKey().UntypedHexString()); err != nil {
			_ = nc.Close()

			return nil //nolint:nilerr
		}
	}

	base := context.WithoutCancel(r.Context())

	if v := r.Header.Get(derp.IdealNodeHeader); v != "" {
		base = derpserver.IdealNodeContextKey.WithValue(base, v)
	}
	go s.Serve(base, nc, brw.Reader, clientAddr(r), "tcp")

	return nil
}

func (s *Server) ServeWebSocket(rw http.ResponseWriter, r *http.Request) {
	ws, err := websocket.Accept(rw, r, &websocket.AcceptOptions{
		Subprotocols:    []string{"derp"},
		OriginPatterns:  []string{"*"},
		CompressionMode: websocket.CompressionDisabled,
	})
	if err != nil {
		_ = caelum.Debug("websocket accept failed", caelum.Err(err))

		return
	}
	defer func() { _ = ws.Close(websocket.StatusInternalError, "closing") }()

	if ws.Subprotocol() != "derp" {
		_ = ws.Close(websocket.StatusPolicyViolation, "client must speak the derp subprotocol")

		return
	}

	remote := clientAddr(r)
	nc := wsconn.NetConn(r.Context(), ws, websocket.MessageBinary, remote)
	s.Serve(context.WithoutCancel(r.Context()), nc, nil, remote, "websocket")
}

func (s *Server) Serve(ctx context.Context, nc net.Conn, hijacked *bufio.Reader, remote, transportName string) {
	ctx, cancel := context.WithCancel(ctx) //nolint:gosec
	c := &transport.Stream{
		Conn: nc,
		Session: &transport.Session{
			Verified:  s.VerifyClients || s.VerifyClientURL != "",
			ID:        rand.Text(),
			Remote:    remote,
			Transport: transportName,
			Started:   time.Now().UTC(),
		},
		Context: ctx,
		Cancel:  cancel,
	}

	c.Stop = func() { _ = c.Close() }
	ctx = context.WithValue(ctx, transport.ConnKey{}, transport.Admission{Client: s.verifier, URL: s.VerifyClientURL, Admit: func(node string) bool {
		return s.Dispatcher.Admit(c.Session, node)
	}})

	if !s.Dispatcher.Register(c.Session) {
		_ = c.Close()

		return
	}
	defer s.Dispatcher.Finish(c.Session)
	defer func() { _ = c.Close() }()
	defer func() {
		if e := recover(); e != nil {
			_ = caelum.Error("derp connection panic",
				caelum.String("remote", remote), caelum.Any("panic", e), caelum.String("stack", string(debug.Stack())))
		}
	}()

	reader := net.Conn(c)
	if hijacked != nil && hijacked.Buffered() > 0 {
		c.Up.Add(int64(hijacked.Buffered()))
		reader = netutil.NewDrainBufConn(c, hijacked)
	}

	_, port, _ := net.SplitHostPort(nc.RemoteAddr().String())
	if port == "" {
		port = "0"
	}

	s.derp.Accept(ctx, c, bufio.NewReadWriter(bufio.NewReaderSize(reader, 1<<10), nil), net.JoinHostPort(remote, port))
}

func clientAddr(r *http.Request) string {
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
