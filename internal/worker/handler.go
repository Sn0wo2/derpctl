package worker

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"expvar"
	"fmt"
	"io"
	"net"
	"net/http"
	"runtime/debug"
	"strings"
	"time"

	"github.com/Sn0wo2/caelum"
	"github.com/coder/websocket"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"tailscale.com/derp"
	"tailscale.com/derp/derpserver"
	"tailscale.com/net/netutil"
	"tailscale.com/net/wsconn"
	"tailscale.com/tsweb/varz"

	"github.com/Sn0wo2/derpctl/internal/logx"
	"github.com/Sn0wo2/derpctl/internal/netx"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/Sn0wo2/derpctl/internal/worker/traffic"
)

type debugWriter struct{}

func (debugWriter) Write(p []byte) (int, error) {
	logx.Debug(string(bytes.TrimSpace(p)))

	return len(p), nil
}

func text(s string) http.HandlerFunc {
	return func(rw http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(rw, s) }
}

var healthz = text("ok\n")

func (w *Worker) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/derp", w.serveDERP)
	mux.HandleFunc("/derp/probe", derpserver.ProbeHandler)
	mux.HandleFunc("/derp/latency-check", derpserver.ProbeHandler)
	mux.HandleFunc("/generate_204", derpserver.ServeNoContent)
	mux.Handle("GET /robots.txt", text("User-agent: *\nDisallow: /\n"))
	mux.Handle("GET /healthz", healthz)
	mux.Handle("GET /{$}", text("derpctl DERP relay\n"))

	if w.cfg.APIToken != "" {
		mux.Handle("/worker/v1/", w.authorized(w.apiHandler().ServeHTTP))
		mux.Handle("GET /metrics", w.authorized(w.serveMetrics))
		mux.Handle("GET /debug/clients", w.authorized(w.derp.ServeDebugClients))
	}

	return mux
}

func (w *Worker) serveMetrics(rw http.ResponseWriter, r *http.Request) {
	promhttp.HandlerFor(w.metrics.reg, promhttp.HandlerOpts{DisableCompression: true}).ServeHTTP(rw, r)
	varz.WritePrometheusExpvar(rw, expvar.KeyValue{Key: "derp", Value: w.derp.ExpVar(false)})
}

func (w *Worker) serveDERP(rw http.ResponseWriter, r *http.Request) {
	upgrade := strings.ToLower(r.Header.Get("Upgrade"))

	if upgrade == "websocket" && strings.Contains(r.Header.Get("Sec-WebSocket-Protocol"), "derp") {
		w.serveWebSocket(rw, r)

		return
	}

	if upgrade != "websocket" && upgrade != "derp" {
		http.Error(rw, "DERP requires connection upgrade", http.StatusUpgradeRequired)

		return
	}

	nc, brw, err := http.NewResponseController(rw).Hijack()
	if err != nil {
		logx.Warn("hijack failed", caelum.Err(err))
		http.Error(rw, "HTTP does not support general TCP support", http.StatusInternalServerError)

		return
	}

	if r.Header.Get(derp.FastStartHeader) != "1" {
		_ = nc.SetWriteDeadline(time.Now().Add(10 * time.Second))

		if _, err := fmt.Fprintf(nc, "HTTP/1.1 101 Switching Protocols\r\n"+
			"Upgrade: DERP\r\n"+
			"Connection: Upgrade\r\n"+
			"Derp-Version: %v\r\n"+
			"Derp-Public-Key: %s\r\n\r\n",
			derp.ProtocolVersion, w.derp.PublicKey().UntypedHexString()); err != nil {
			_ = nc.Close()

			return
		}
	}

	base := context.WithoutCancel(r.Context())
	if v := r.Header.Get(derp.IdealNodeHeader); v != "" {
		base = derpserver.IdealNodeContextKey.WithValue(base, v)
	}

	go w.serve(base, nc, brw.Reader, netx.ClientAddr(r), wire.TransportTCP)
}

func (w *Worker) authorized(next http.HandlerFunc) http.Handler {
	want := []byte(w.cfg.APIToken)

	return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		scheme, token, _ := strings.Cut(r.Header.Get("Authorization"), " ")
		if !strings.EqualFold(scheme, "Bearer") || subtle.ConstantTimeCompare([]byte(strings.TrimSpace(token)), want) != 1 {
			http.Error(rw, "unauthorized", http.StatusUnauthorized)

			return
		}

		if !w.app.Begin() {
			http.Error(rw, "shutting down", http.StatusServiceUnavailable)

			return
		}
		defer w.app.End()

		next(rw, r)
	})
}

func (w *Worker) serveWebSocket(rw http.ResponseWriter, r *http.Request) {
	ws, err := websocket.Accept(rw, r, &websocket.AcceptOptions{
		Subprotocols:    []string{"derp"},
		OriginPatterns:  []string{"*"},
		CompressionMode: websocket.CompressionDisabled,
	})
	if err != nil {
		logx.Debug("websocket accept failed", caelum.Err(err))

		return
	}

	defer func() { _ = ws.Close(websocket.StatusInternalError, "closing") }()

	if ws.Subprotocol() != "derp" {
		_ = ws.Close(websocket.StatusPolicyViolation, "client must speak the derp subprotocol")

		return
	}

	remote := netx.ClientAddr(r)
	nc := wsconn.NetConn(r.Context(), ws, websocket.MessageBinary, remote)
	w.serve(context.WithoutCancel(r.Context()), nc, nil, remote, wire.TransportWebSocket)
}

func (w *Worker) serve(ctx context.Context, nc net.Conn, hijacked *bufio.Reader, remote, transport string) {
	ctx, cancel := context.WithCancel(ctx) //nolint:gosec // cancel is owned by the stream and invoked on Close

	c := &traffic.Stream{
		Conn: nc,
		Session: &traffic.Session{
			ID:        rand.Text(),
			Remote:    remote,
			Transport: transport,
			Started:   time.Now().UTC(),
		},
		Context: ctx,
		Cancel:  cancel,
	}
	c.Stop = func() { _ = c.Close() }
	ctx = context.WithValue(ctx, connKey{}, func(node string) bool { return w.admit(c.Session, node) })

	if !w.register(c.Session) {
		_ = c.Close()

		return
	}

	defer w.finish(c.Session)
	defer func() { _ = c.Close() }()

	defer func() {
		if e := recover(); e != nil {
			logx.Error("derp connection panic",
				caelum.String("remote", remote), caelum.Any("panic", e), caelum.String("stack", string(debug.Stack())))

			_ = c.Close()
		}
	}()

	reader := net.Conn(c)

	if hijacked != nil && hijacked.Buffered() > 0 {
		c.Up.Add(int64(hijacked.Buffered()))

		reader = netutil.NewDrainBufConn(c, hijacked)
	}

	w.derp.Accept(ctx, c, bufio.NewReadWriter(bufio.NewReaderSize(reader, 1<<10), nil), remote)
}
