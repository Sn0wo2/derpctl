package worker

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Sn0wo2/caelum"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/veynu/nodus"
	"tailscale.com/atomicfile"
	"tailscale.com/derp/derpserver"
	"tailscale.com/net/stunserver"
	"tailscale.com/types/key"

	"github.com/Sn0wo2/derpctl/internal/ledger"
	"github.com/Sn0wo2/derpctl/internal/logx"
	"github.com/Sn0wo2/derpctl/internal/netx"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/Sn0wo2/derpctl/internal/worker/traffic"
)

type Config struct {
	DataDir string
	Listen  string

	APIToken   string
	STUNListen string

	RelayPort            uint16
	RelayAuthKey         string
	RelayControlURL      string
	RelayHostname        string
	RelayStateDir        string
	RelayTags            []string
	RelayStaticEndpoints []string
	RelayEnabled         bool

	FlushInterval, SweepInterval time.Duration
	TCPWriteTimeout              time.Duration
	ReadHeaderTimeout            time.Duration

	Version string
}

var DefaultConfig = Config{
	Listen:            "127.0.0.1:8081",
	FlushInterval:     2 * time.Second,
	SweepInterval:     time.Second,
	TCPWriteTimeout:   2 * time.Second,
	ReadHeaderTimeout: 10 * time.Second,
}

type Worker struct {
	app        *nodus.Context
	cfg        Config
	derp       *derpserver.Server
	ledger     *ledger.Ledger
	metrics    *metrics
	stun       *stunserver.STUNServer
	relay      *relaySupervisor
	listener   net.Listener
	policyPath string

	flushMu       sync.Mutex
	pending       []wire.Record
	ledgerBlocked atomic.Bool
	policyMu      sync.Mutex

	mu           sync.Mutex
	info         wire.WorkerInfo
	conns        map[string]*traffic.Session
	devices      map[string]device
	finishedUp   int64
	finishedDown int64
}

func New(cfg Config) (*Worker, error) {
	cfg, err := cfg.normalize()
	if err != nil {
		return nil, err
	}

	return &Worker{
		cfg:        cfg,
		policyPath: filepath.Join(cfg.DataDir, "policy.json"),
		conns:      map[string]*traffic.Session{},
		info: wire.WorkerInfo{
			Version:   cfg.Version,
			BootID:    rand.Text(),
			StartedAt: time.Now().UTC(),
		},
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

	priv, err := loadKey(filepath.Join(w.cfg.DataDir, "derp.key"))
	if err != nil {
		return err
	}

	w.info.PublicKey = priv.Public().String()

	if w.ledger, err = ledger.Open(app, filepath.Join(w.cfg.DataDir, "ledger.db")); err != nil {
		return err
	}

	reg, err := app.Require[*prometheus.Registry]()
	if err != nil {
		return err
	}

	if w.metrics, err = newMetrics(w, reg); err != nil {
		return err
	}

	if _, err := app.Register(w.metrics); err != nil {
		return errors.Join(err, w.metrics.Close())
	}

	w.derp = derpserver.New(priv, logx.Logf("derp: ", caelum.LevelDebug))
	w.derp.SetVerifyClientURL(admitScheme + "://worker/admit")
	w.derp.SetVerifyClientURLFailOpen(false)
	w.derp.SetTCPWriteTimeout(w.cfg.TCPWriteTimeout)

	if w.cfg.RelayEnabled {
		if w.relay, err = newRelaySupervisor(w); err != nil {
			return err
		}
	}

	w.restore()

	if w.listener, err = netx.Listen(app, w.cfg.Listen); err != nil {
		return err
	}

	if w.cfg.STUNListen != "" {
		w.stun = stunserver.New(app)
		if err := w.stun.Listen(w.cfg.STUNListen); err != nil {
			return err
		}
	}

	srv := &http.Server{
		Handler:           w.handler(),
		ReadHeaderTimeout: w.cfg.ReadHeaderTimeout,
		ErrorLog:          log.New(debugWriter{}, "", 0),
	}

	if err := app.BeforeCleanup(func() error {
		w.flush()

		if n := len(w.pending); n > 0 {
			return fmt.Errorf("ledger: %d records not persisted on shutdown", n)
		}

		return nil
	}); err != nil {
		return err
	}

	if err := app.Go(func(ctx context.Context) error {
		<-ctx.Done()

		_ = srv.Close()

		w.closeConns()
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
	}{{w.cfg.FlushInterval, w.flush}, {w.cfg.SweepInterval, w.sweep}} {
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

	return app.Go(func(context.Context) error {
		if err := srv.Serve(w.listener); !errors.Is(err, http.ErrServerClosed) {
			return err
		}

		return nil
	})
}

func (c Config) normalize() (Config, error) {
	if c.DataDir == "" {
		return c, errors.New("data dir is required")
	}

	c.Listen = cmp.Or(c.Listen, DefaultConfig.Listen)
	c.FlushInterval = cmp.Or(max(c.FlushInterval, 0), DefaultConfig.FlushInterval)
	c.SweepInterval = cmp.Or(max(c.SweepInterval, 0), DefaultConfig.SweepInterval)
	c.TCPWriteTimeout = cmp.Or(max(c.TCPWriteTimeout, 0), DefaultConfig.TCPWriteTimeout)
	c.ReadHeaderTimeout = cmp.Or(max(c.ReadHeaderTimeout, 0), DefaultConfig.ReadHeaderTimeout)

	return c, nil
}

func loadKey(path string) (key.NodePrivate, error) {
	var f struct {
		PrivateKey key.NodePrivate `json:"PrivateKey"`
	}

	switch data, err := os.ReadFile(path); { //nolint:gosec // key path is operator-configured
	case err == nil:
		if err = json.Unmarshal(data, &f); err == nil && f.PrivateKey.IsZero() {
			err = errors.New("missing private key")
		}

		if err != nil {
			return key.NodePrivate{}, fmt.Errorf("read %s: %w", path, err)
		}

		return f.PrivateKey, nil
	case !errors.Is(err, fs.ErrNotExist):
		return key.NodePrivate{}, err
	}

	f.PrivateKey = key.NewNode()

	data, err := json.Marshal(f)
	if err != nil {
		return key.NodePrivate{}, err
	}

	return f.PrivateKey, atomicfile.WriteFile(path, data, 0o600)
}
