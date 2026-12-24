package inbound

import (
	"context"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/Sn0wo2/caelum"
	httpx "github.com/Sn0wo2/derpctl/internal/common/http"
	"github.com/Sn0wo2/derpctl/internal/dispatch"
	"github.com/Sn0wo2/derpctl/internal/router"
	"github.com/Sn0wo2/derpctl/internal/stats"
	"github.com/Sn0wo2/derpctl/internal/transport"
	"github.com/labstack/echo/v5"
	"github.com/veynu/nodus"
	"tailscale.com/derp/derpserver"
	"tailscale.com/net/stunserver"
	"tailscale.com/types/key"
)

type Config struct {
	DataDir                      string
	Listen                       string
	VerifyClients                bool
	VerifyClientURL              string
	STUNListen                   string
	APIToken                     string
	TCPWriteTimeout              time.Duration
	ReadHeaderTimeout            time.Duration
	FlushInterval, SweepInterval time.Duration
}

type Server struct {
	app      *nodus.Context
	cfg      Config
	priv     key.NodePrivate
	derp     *derpserver.Server
	stun     *stunserver.STUNServer
	listener net.Listener
	router   *router.Router
	dispatch *dispatch.Dispatcher
	metrics  *stats.WorkerMetrics
	Mount    func(*echo.Echo)
}

func New(cfg Config, priv key.NodePrivate, r *router.Router, d *dispatch.Dispatcher, m *stats.WorkerMetrics) *Server {
	return &Server{cfg: cfg, priv: priv, router: r, dispatch: d, metrics: m}
}

func (s *Server) Addr() string                  { return s.listener.Addr().String() }
func (s *Server) DERP() *derpserver.Server      { return s.derp }
func (s *Server) Metrics() *stats.WorkerMetrics { return s.metrics }

func (s *Server) Enable(app *nodus.Context) error {
	s.app = app

	if err := transport.InstallAdmitTransport(); err != nil {
		return err
	}

	if err := os.MkdirAll(s.cfg.DataDir, 0o700); err != nil {
		return err
	}

	s.derp = derpserver.New(s.priv, func(format string, args ...any) {
		_ = caelum.Log(caelum.LevelDebug, "derp: "+fmt.Sprintf(format, args...))
	})
	s.derp.SetVerifyClient(s.cfg.VerifyClients)
	s.derp.SetVerifyClientURL(transport.AdmitScheme + "://worker/admit")
	s.derp.SetVerifyClientURLFailOpen(false)
	s.derp.SetTCPWriteTimeout(s.cfg.TCPWriteTimeout)

	ln, err := transport.Listen(app, s.cfg.Listen)
	if err != nil {
		return err
	}

	s.listener = ln

	if s.cfg.STUNListen != "" {
		s.stun = stunserver.New(app)
		if err := s.stun.Listen(s.cfg.STUNListen); err != nil {
			return err
		}
	}

	if err := app.BeforeCleanup(func() error {
		s.dispatch.Flush()

		if n := s.dispatch.Pending(); n > 0 {
			return fmt.Errorf("ledger: %d records not persisted on shutdown", n)
		}

		return nil
	}); err != nil {
		return err
	}

	if err := app.Go(func(ctx context.Context) error {
		<-ctx.Done()

		for _, c := range s.dispatch.SnapshotConns() {
			s.dispatch.Kick(c, "shutdown")
		}

		_ = s.derp.Close()

		return nil
	}); err != nil {
		return err
	}

	if s.stun != nil {
		if err := app.Go(func(context.Context) error { return s.stun.Serve() }); err != nil {
			return err
		}
	}

	for _, task := range []struct {
		interval time.Duration
		run      func()
	}{
		{s.cfg.FlushInterval, s.dispatch.Flush},
		{s.cfg.SweepInterval, func() { s.dispatch.Sweep(time.Now()) }},
	} {
		if err := app.Go(func(ctx context.Context) error {
			ticker := time.NewTicker(task.interval)
			defer ticker.Stop()

			for {
				select {
				case <-ctx.Done():
					return nil
				case <-ticker.C:
					task.run()
				}
			}
		}); err != nil {
			return err
		}
	}

	e := s.Routes()
	if s.Mount != nil {
		s.Mount(e)
	}

	return app.Go(func(ctx context.Context) error {
		return echo.StartConfig{
			Listener:   s.listener,
			HideBanner: true,
			HidePort:   true,
			BeforeServeFunc: func(srv *http.Server) error {
				srv.BaseContext = func(net.Listener) context.Context { return app }
				srv.ReadTimeout = 0
				srv.ReadHeaderTimeout = s.cfg.ReadHeaderTimeout
				srv.ErrorLog = log.New(DebugWriter{}, "", 0)

				return nil
			},
		}.Start(ctx, e)
	})
}

func (s *Server) Routes() *echo.Echo {
	e := echo.New()
	e.HTTPErrorHandler = httpx.ErrorHandler
	raw := func(h http.HandlerFunc) echo.HandlerFunc {
		return func(c *echo.Context) error {
			h(c.Response(), c.Request())

			return nil
		}
	}

	e.Any("/derp", s.ServeDERP)
	e.Any("/derp/probe", raw(derpserver.ProbeHandler))
	e.Any("/derp/latency-check", raw(derpserver.ProbeHandler))
	e.Any("/generate_204", raw(derpserver.ServeNoContent))
	e.GET("/robots.txt", func(c *echo.Context) error { return c.String(http.StatusOK, "User-agent: *\nDisallow: /\n") })
	e.GET("/healthz", func(c *echo.Context) error { return c.String(http.StatusOK, "ok\n") })
	e.GET("/", func(c *echo.Context) error { return c.String(http.StatusOK, "derpctl DERP relay\n") })

	return e
}
