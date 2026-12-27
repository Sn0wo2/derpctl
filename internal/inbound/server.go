package inbound

import (
	"context"
	"fmt"
	"log"
	"net"
	"net/http"
	"time"

	"github.com/Sn0wo2/caelum"
	"github.com/Sn0wo2/derpctl/internal/control/api/httpx"
	"github.com/Sn0wo2/derpctl/internal/dispatch"
	"github.com/Sn0wo2/derpctl/internal/transport"
	"github.com/go-resty/resty/v2"
	"github.com/labstack/echo/v5"
	"github.com/veynu/nodus"
	"tailscale.com/derp/derpserver"
	"tailscale.com/net/stunserver"
	"tailscale.com/types/key"
)

type Config struct {
	Listen                       string
	VerifyClients                bool
	VerifyClientURL              string
	STUNListen                   string
	TCPWriteTimeout              time.Duration
	ReadHeaderTimeout            time.Duration
	FlushInterval, SweepInterval time.Duration
}

type Server struct {
	Config
	derp     *derpserver.Server
	verifier *resty.Client
	stun     *stunserver.STUNServer

	Dispatcher *dispatch.Dispatcher
}

func (s *Server) Start(app *nodus.Context, privateKey key.NodePrivate) error {
	if err := transport.InstallAdmitTransport(); err != nil {
		return err
	}

	if s.VerifyClientURL != "" {
		s.verifier = resty.New().SetRedirectPolicy(resty.NoRedirectPolicy()).SetResponseBodyLimit(4096)

		if err := app.BeforeCleanup(func() error {
			s.verifier.GetClient().CloseIdleConnections()

			return nil
		}); err != nil {
			return err
		}
	}

	s.derp = derpserver.New(privateKey, func(format string, args ...any) {
		_ = caelum.Log(caelum.LevelDebug, "derp: "+fmt.Sprintf(format, args...))
	})
	s.derp.SetVerifyClient(s.VerifyClients)
	s.derp.SetVerifyClientURL(transport.AdmitScheme + "://worker/admit")
	s.derp.SetVerifyClientURLFailOpen(false)
	s.derp.SetTCPWriteTimeout(s.TCPWriteTimeout)

	ln, err := transport.Listen(app, s.Listen)
	if err != nil {
		return err
	}

	if s.STUNListen != "" {
		s.stun = stunserver.New(app)
		if err := s.stun.Listen(s.STUNListen); err != nil {
			return err
		}
	}

	if err := app.BeforeCleanup(func() error {
		if n := s.Dispatcher.Flush(); n > 0 {
			return fmt.Errorf("ledger: %d records not persisted on shutdown", n)
		}

		return nil
	}); err != nil {
		return err
	}

	if err := app.Go(func(ctx context.Context) error {
		<-ctx.Done()

		s.Dispatcher.Shutdown()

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

	if err := app.Go(func(ctx context.Context) error {
		sweep := time.NewTicker(s.SweepInterval)
		defer sweep.Stop()

		for {
			select {
			case <-ctx.Done():
				return nil
			case <-sweep.C:
				s.Dispatcher.Sweep(time.Now())
			}
		}
	}); err != nil {
		return err
	}

	e := echo.New()
	e.HTTPErrorHandler = httpx.ErrorHandler
	probe := echo.WrapHandler(http.HandlerFunc(derpserver.ProbeHandler))

	e.Any("/derp", s.ServeDERP)
	e.Any("/derp/probe", probe)
	e.Any("/derp/latency-check", probe)
	e.Any("/generate_204", echo.WrapHandler(http.HandlerFunc(derpserver.ServeNoContent)))

	return app.Go(func(ctx context.Context) error {
		return echo.StartConfig{
			Listener:   ln,
			HideBanner: true,
			HidePort:   true,
			BeforeServeFunc: func(srv *http.Server) error {
				srv.BaseContext = func(net.Listener) context.Context { return app }
				srv.ReadTimeout = 0
				srv.ReadHeaderTimeout = s.ReadHeaderTimeout
				srv.ErrorLog = log.New(DebugWriter{}, "", 0)

				return nil
			},
		}.Start(ctx, e)
	})
}
