package worker

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"expvar"
	"fmt"
	"net"
	"net/http"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"github.com/Sn0wo2/caelum"
	"github.com/coder/websocket"
	"github.com/labstack/echo/v5"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"tailscale.com/derp"
	"tailscale.com/derp/derpserver"
	"tailscale.com/net/netutil"
	"tailscale.com/net/wsconn"
	"tailscale.com/tsweb/varz"

	"github.com/Sn0wo2/derpctl/internal/utils"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/Sn0wo2/derpctl/internal/worker/traffic"
)

type DebugWriter struct{}

func (DebugWriter) Write(p []byte) (int, error) {
	_ = caelum.Debug(strings.TrimSpace(string(p)))

	return len(p), nil
}

func (w *Worker) Routes() *echo.Echo {
	e := echo.New()
	e.HTTPErrorHandler = (utils.HTTP{}).ErrorHandler
	raw := func(h http.HandlerFunc) echo.HandlerFunc {
		return func(c *echo.Context) error {
			h(c.Response(), c.Request())

			return nil
		}
	}

	e.Any("/derp", w.ServeDERP)
	e.Any("/derp/probe", raw(derpserver.ProbeHandler))
	e.Any("/derp/latency-check", raw(derpserver.ProbeHandler))
	e.Any("/generate_204", raw(derpserver.ServeNoContent))
	e.GET("/robots.txt", func(c *echo.Context) error { return c.String(http.StatusOK, "User-agent: *\nDisallow: /\n") })
	e.GET("/healthz", func(c *echo.Context) error { return c.String(http.StatusOK, "ok\n") })
	e.GET("/", func(c *echo.Context) error { return c.String(http.StatusOK, "derpctl DERP relay\n") })

	if w.cfg.APIToken == "" {
		return e
	}

	auth := func(next echo.HandlerFunc) echo.HandlerFunc {
		want := []byte(w.cfg.APIToken)

		return func(c *echo.Context) error {
			scheme, token, _ := strings.Cut(c.Request().Header.Get("Authorization"), " ")
			if !strings.EqualFold(scheme, "Bearer") || subtle.ConstantTimeCompare([]byte(strings.TrimSpace(token)), want) != 1 {
				return (utils.HTTP{}).Unauthorized()
			}

			if !w.app.Begin() {
				return echo.NewHTTPError(http.StatusServiceUnavailable, "shutting down")
			}

			defer w.app.End()

			return next(c)
		}
	}
	e.GET("/metrics", func(c *echo.Context) error {
		promhttp.HandlerFor(w.metrics.reg, promhttp.HandlerOpts{DisableCompression: true}).ServeHTTP(c.Response(), c.Request())
		varz.WritePrometheusExpvar(c.Response(), expvar.KeyValue{Key: "derp", Value: w.derp.ExpVar(false)})

		return nil
	}, auth)
	e.GET("/debug/clients", raw(w.derp.ServeDebugClients), auth)
	g := e.Group("/worker/v1", auth)
	g.GET("/info", func(c *echo.Context) error { return c.JSON(http.StatusOK, w.Snapshot()) })
	g.PUT("/policy", func(c *echo.Context) error {
		if r := c.Request(); r.Body == nil || r.Body == http.NoBody || r.ContentLength == 0 {
			return &utils.Error{Status: http.StatusBadRequest, Message: "invalid policy"}
		}

		var p wire.Policy
		if err := (utils.HTTP{}).Bind(c, &p); err != nil {
			return err
		}

		if err := w.Update(p); err != nil {
			return echo.NewHTTPError(http.StatusInternalServerError, "persist policy failed: "+err.Error())
		}

		return c.NoContent(http.StatusNoContent)
	})
	g.GET("/records", func(c *echo.Context) error {
		limit := maxRecords
		if n, err := strconv.Atoi(c.QueryParam("limit")); err == nil && n > 0 {
			limit = min(n, maxRecords)
		}

		var recs []wire.Record

		if err := w.ledger.db.Order("seq").Limit(limit).Find(&recs).Error; err != nil {
			return (utils.HTTP{}).Internal()
		}

		return c.JSON(http.StatusOK, wire.RecordsResponse{
			StreamID: w.ledger.StreamID(),
			Info:     w.Snapshot(),
			Records:  recs,
			Conns:    w.LiveConns(),
		})
	})
	g.POST("/ack", func(c *echo.Context) error {
		if r := c.Request(); r.Body == nil || r.Body == http.NoBody || r.ContentLength == 0 {
			return &utils.Error{Status: http.StatusBadRequest, Message: "invalid request"}
		}

		var req wire.AckRequest
		if err := (utils.HTTP{}).Bind(c, &req); err != nil {
			return err
		}

		if err := w.ledger.db.Where("seq <= ?", req.Seq).Delete(&wire.Record{}).Error; err != nil {
			return (utils.HTTP{}).Internal()
		}

		return c.NoContent(http.StatusNoContent)
	})

	return e
}

func (w *Worker) ServeDERP(c *echo.Context) error {
	r, rw := c.Request(), c.Response()

	upgrade := strings.ToLower(r.Header.Get("Upgrade"))
	if upgrade == "websocket" && strings.Contains(r.Header.Get("Sec-WebSocket-Protocol"), "derp") {
		w.ServeWebSocket(rw, r)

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
			derp.ProtocolVersion, w.derp.PublicKey().UntypedHexString()); err != nil {
			_ = nc.Close()

			return nil //nolint:nilerr
		}
	}

	base := context.WithoutCancel(r.Context())

	if v := r.Header.Get(derp.IdealNodeHeader); v != "" {
		base = derpserver.IdealNodeContextKey.WithValue(base, v)
	}
	go w.Serve(base, nc, brw.Reader, (utils.Net{}).ClientAddr(r), wire.TransportTCP)

	return nil
}

func (w *Worker) ServeWebSocket(rw http.ResponseWriter, r *http.Request) {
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

	remote := (utils.Net{}).ClientAddr(r)
	nc := wsconn.NetConn(r.Context(), ws, websocket.MessageBinary, remote)
	w.Serve(context.WithoutCancel(r.Context()), nc, nil, remote, wire.TransportWebSocket)
}

func (w *Worker) Serve(ctx context.Context, nc net.Conn, hijacked *bufio.Reader, remote, transport string) {
	ctx, cancel := context.WithCancel(ctx) //nolint:gosec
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
	ctx = context.WithValue(ctx, ConnKey{}, func(node string) bool { return w.Admit(c.Session, node) })

	if !w.Register(c.Session) {
		_ = c.Close()

		return
	}
	defer w.Finish(c.Session)
	defer func() { _ = c.Close() }()
	defer func() {
		if e := recover(); e != nil {
			_ = caelum.Error("derp connection panic",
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
