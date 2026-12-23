package worker

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Sn0wo2/caelum"
	"github.com/labstack/echo/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/spf13/pflag"
	"github.com/veynu/nodus"
	"tailscale.com/derp/derpserver"
	"tailscale.com/net/stunserver"

	"github.com/Sn0wo2/derpctl/internal/utils"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/Sn0wo2/derpctl/internal/worker/traffic"
)

type Config struct {
	DataDir                      string
	Listen                       string
	APIToken                     string
	STUNListen                   string
	RelayPort                    uint16
	RelayAuthKey                 string
	RelayControlURL              string
	RelayHostname                string
	RelayStateDir                string
	RelayTags                    []string
	RelayStaticEndpoints         []string
	RelayEnabled                 bool
	FlushInterval, SweepInterval time.Duration
	TCPWriteTimeout              time.Duration
	ReadHeaderTimeout            time.Duration
	Version                      string
}

var DefaultConfig = Config{
	Listen:            "127.0.0.1:8081",
	FlushInterval:     2 * time.Second,
	SweepInterval:     time.Second,
	TCPWriteTimeout:   2 * time.Second,
	ReadHeaderTimeout: 10 * time.Second,
}

type Worker struct {
	app           *nodus.Context
	cfg           Config
	derp          *derpserver.Server
	ledger        *Ledger
	metrics       *Metrics
	stun          *stunserver.STUNServer
	relay         *RelaySupervisor
	listener      net.Listener
	policyPath    string
	flushMu       sync.Mutex
	pending       []wire.Record
	ledgerBlocked atomic.Bool
	policyMu      sync.Mutex
	mu            sync.Mutex
	info          wire.WorkerInfo
	conns         map[string]*traffic.Session
	devices       map[string]Device
	finishedUp    int64
	finishedDown  int64
}

func New(cfg Config) (*Worker, error) {
	cfg, err := cfg.Normalize()
	if err != nil {
		return nil, err
	}

	return &Worker{
		cfg:        cfg,
		policyPath: filepath.Join(cfg.DataDir, "policy.json"),
		conns:      map[string]*traffic.Session{},
		info:       wire.WorkerInfo{Version: cfg.Version, BootID: rand.Text(), StartedAt: time.Now().UTC()},
	}, nil
}

func (w *Worker) Addr() string { return w.listener.Addr().String() }

func (w *Worker) Enable(app *nodus.Context) error {
	w.app = app

	if err := registerAdmit(); err != nil {
		return err
	}

	if err := os.MkdirAll(w.cfg.DataDir, 0o700); err != nil {
		return err
	}

	priv, err := (utils.Key{}).Load(filepath.Join(w.cfg.DataDir, "derp.key"))
	if err != nil {
		return err
	}

	w.info.PublicKey = priv.Public().String()
	if w.ledger, err = OpenLedger(app, filepath.Join(w.cfg.DataDir, "ledger.db")); err != nil {
		return err
	}

	reg, err := app.Require[*prometheus.Registry]()
	if err != nil {
		return err
	}

	if w.metrics, err = NewMetrics(w, reg); err != nil {
		return err
	}

	if _, err := app.Register(w.metrics); err != nil {
		return errors.Join(err, w.metrics.Close())
	}

	w.derp = derpserver.New(priv, func(format string, args ...any) {
		_ = caelum.Log(caelum.LevelDebug, "derp: "+fmt.Sprintf(format, args...))
	})
	w.derp.SetVerifyClientURL(admitScheme + "://worker/admit")
	w.derp.SetVerifyClientURLFailOpen(false)
	w.derp.SetTCPWriteTimeout(w.cfg.TCPWriteTimeout)

	if w.cfg.RelayEnabled {
		if w.relay, err = NewRelaySupervisor(w); err != nil {
			return err
		}
	}

	w.Restore()

	if w.listener, err = (utils.Net{}).Listen(app, w.cfg.Listen); err != nil {
		return err
	}

	if w.cfg.STUNListen != "" {
		w.stun = stunserver.New(app)
		if err := w.stun.Listen(w.cfg.STUNListen); err != nil {
			return err
		}
	}

	if err := app.BeforeCleanup(func() error {
		w.Flush()

		if n := len(w.pending); n > 0 {
			return fmt.Errorf("ledger: %d records not persisted on shutdown", n)
		}

		return nil
	}); err != nil {
		return err
	}

	if err := app.Go(func(ctx context.Context) error {
		<-ctx.Done()

		w.mu.Lock()
		for _, c := range w.conns {
			w.Kick(c, "shutdown")
		}
		w.mu.Unlock()

		_ = w.derp.Close()

		return nil
	}); err != nil {
		return err
	}

	if w.stun != nil {
		if err := app.Go(func(context.Context) error { return w.stun.Serve() }); err != nil {
			return err
		}
	}

	if w.relay != nil {
		if err := w.relay.Enable(app); err != nil {
			return err
		}
	}

	for _, task := range []struct {
		interval time.Duration
		run      func()
	}{
		{w.cfg.FlushInterval, w.Flush},
		{w.cfg.SweepInterval, func() {
			now := time.Now()

			w.mu.Lock()
			defer w.mu.Unlock()

			for _, c := range w.conns {
				if d, ok := w.devices[c.Key]; ok && d.Expired(now) {
					w.Kick(c, "expired")
				}
			}
		}},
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

	e := w.Routes()

	return app.Go(func(ctx context.Context) error {
		return echo.StartConfig{
			Listener:   w.listener,
			HideBanner: true,
			HidePort:   true,
			BeforeServeFunc: func(s *http.Server) error {
				s.BaseContext = func(net.Listener) context.Context { return app }
				s.ReadTimeout = 0
				s.ReadHeaderTimeout = w.cfg.ReadHeaderTimeout
				s.ErrorLog = log.New(DebugWriter{}, "", 0)

				return nil
			},
		}.Start(ctx, e)
	})
}

func (c *Config) Normalize() (Config, error) {
	if c.DataDir == "" {
		return *c, errors.New("data dir is required")
	}

	c.Listen = cmp.Or(c.Listen, DefaultConfig.Listen)
	c.FlushInterval = cmp.Or(max(c.FlushInterval, 0), DefaultConfig.FlushInterval)
	c.SweepInterval = cmp.Or(max(c.SweepInterval, 0), DefaultConfig.SweepInterval)
	c.TCPWriteTimeout = cmp.Or(max(c.TCPWriteTimeout, 0), DefaultConfig.TCPWriteTimeout)
	c.ReadHeaderTimeout = cmp.Or(max(c.ReadHeaderTimeout, 0), DefaultConfig.ReadHeaderTimeout)

	return *c, nil
}

func (c *Config) BindServeFlags(fs *pflag.FlagSet) {
	fs.StringVar(&c.STUNListen, "stun-listen", ":3478", "STUN UDP listen address (empty disables STUN)")
	fs.BoolVar(&c.RelayEnabled, "relay", false, "enable peer relay support; the manager decides whether this worker runs one")
	fs.Uint16Var(&c.RelayPort, "relay-port", 0, "peer relay UDP port (0 picks a random port)")
	fs.StringVar(&c.RelayAuthKey, "relay-auth-key", "", "auth key used to join the tailnet or Headscale as the relay node")
	fs.StringVar(&c.RelayControlURL, "relay-control-url", "", "control server URL, e.g. https://hs.example.com for Headscale (empty = Tailscale)")
	fs.StringVar(&c.RelayHostname, "relay-hostname", "", "node name of the relay in the tailnet")
	fs.StringVar(&c.RelayStateDir, "relay-state-dir", "", "relay node state directory (default <data-dir>/relay)")
	fs.StringSliceVar(&c.RelayTags, "relay-tags", nil, "tags advertised by the relay node, e.g. tag:relay")
	fs.StringSliceVar(&c.RelayStaticEndpoints, "relay-static-endpoint", nil, "public ip:port advertised as a relay candidate (repeatable)")
	fs.DurationVar(&c.FlushInterval, "flush-interval", 2*time.Second, "how often per-connection traffic deltas are persisted to the local ledger")
	fs.DurationVar(&c.SweepInterval, "worker-sweep-interval", time.Second, "how often the worker disconnects devices with expired policy")
	fs.DurationVar(&c.TCPWriteTimeout, "tcp-write-timeout", 2*time.Second, "DERP TCP write timeout")
	fs.DurationVar(&c.ReadHeaderTimeout, "worker-read-header-timeout", 10*time.Second, "worker HTTP request header read timeout")
}
