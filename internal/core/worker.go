package core

import (
	"cmp"
	"crypto/rand"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"time"

	nodekey "github.com/Sn0wo2/derpctl/internal/common/key"
	"github.com/Sn0wo2/derpctl/internal/control"
	"github.com/Sn0wo2/derpctl/internal/dispatch"
	"github.com/Sn0wo2/derpctl/internal/inbound"
	"github.com/Sn0wo2/derpctl/internal/outbound"
	"github.com/Sn0wo2/derpctl/internal/router"
	"github.com/Sn0wo2/derpctl/internal/stats"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/Sn0wo2/udprelay"
	"github.com/labstack/echo/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/veynu/nodus"
)

type WorkerConfig struct {
	DataDir                      string
	Listen                       string
	APIToken                     string
	VerifyClients                bool
	VerifyClientURL              string
	STUNListen                   string
	RelayConfigPath              string
	FlushInterval, SweepInterval time.Duration
	TCPWriteTimeout              time.Duration
	ReadHeaderTimeout            time.Duration
	Version                      string
}

var DefaultWorkerConfig = WorkerConfig{
	Listen:            "127.0.0.1:8081",
	FlushInterval:     2 * time.Second,
	SweepInterval:     time.Second,
	TCPWriteTimeout:   2 * time.Second,
	ReadHeaderTimeout: 10 * time.Second,
}

func (c WorkerConfig) Normalize() (WorkerConfig, error) {
	if c.DataDir == "" {
		return c, errors.New("data dir is required")
	}

	if c.VerifyClientURL != "" {
		u, err := url.Parse(c.VerifyClientURL)
		if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Hostname() == "" || u.Fragment != "" {
			return c, errors.New("verify-client-url requires an HTTP(S) URL")
		}
	}
	c.Listen = cmp.Or(c.Listen, DefaultWorkerConfig.Listen)
	c.FlushInterval = cmp.Or(max(c.FlushInterval, 0), DefaultWorkerConfig.FlushInterval)
	c.SweepInterval = cmp.Or(max(c.SweepInterval, 0), DefaultWorkerConfig.SweepInterval)
	c.TCPWriteTimeout = cmp.Or(max(c.TCPWriteTimeout, 0), DefaultWorkerConfig.TCPWriteTimeout)
	c.ReadHeaderTimeout = cmp.Or(max(c.ReadHeaderTimeout, 0), DefaultWorkerConfig.ReadHeaderTimeout)

	return c, nil
}

type Worker struct {
	cfg      WorkerConfig
	info     wire.WorkerInfo
	router   *router.Router
	dispatch *dispatch.Dispatcher
	ledger   *stats.Ledger
	metrics  *stats.WorkerMetrics
	inbound  *inbound.Server
	Relays   []outbound.RelayConfig
}

func NewWorker(cfg WorkerConfig) (*Worker, error) {
	cfg, err := cfg.Normalize()
	if err != nil {
		return nil, err
	}

	relays, err := outbound.LoadRelays(cfg.RelayConfigPath, cfg.DataDir)
	if err != nil {
		return nil, err
	}

	return &Worker{
		cfg:    cfg,
		Relays: relays,
		info:   wire.WorkerInfo{VerifyClients: cfg.VerifyClients || cfg.VerifyClientURL != "", Version: cfg.Version, BootID: rand.Text(), StartedAt: time.Now().UTC()},
	}, nil
}

func (w *Worker) Addr() string { return w.inbound.Addr() }

func (w *Worker) Snapshot() wire.WorkerInfo {
	info := w.info
	info.AppliedRevision = w.router.Revision()
	return info
}

func (w *Worker) Enable(app *nodus.Context) error {
	w.info.AppliedRevision = 0

	if err := os.MkdirAll(w.cfg.DataDir, 0o700); err != nil {
		return err
	}

	priv, err := nodekey.Load(filepath.Join(w.cfg.DataDir, "derp.key"))
	if err != nil {
		return err
	}

	w.info.PublicKey = priv.Public().String()

	if w.ledger, err = stats.OpenLedger(app, filepath.Join(w.cfg.DataDir, "ledger.db")); err != nil {
		return err
	}

	reg, err := app.Require[*prometheus.Registry]()
	if err != nil {
		return err
	}

	if w.metrics, err = stats.NewWorkerMetrics(reg, func() (int64, int64) { return w.dispatch.Traffic() }, w.ledger.Pending); err != nil {
		return err
	}

	if _, err := app.Register(w.metrics); err != nil {
		return errors.Join(err, w.metrics.Close())
	}

	w.router = router.New(filepath.Join(w.cfg.DataDir, "policy.json"), w.metrics, app.Active, func() bool { return w.dispatch.Blocked() })
	w.router.RequirePolicy = w.info.VerifyClients && w.cfg.APIToken != ""
	w.dispatch = dispatch.New(app, w.ledger, w.metrics, w.router)
	w.router.Restore(w.dispatch.SnapshotConns(), w.dispatch.Kick)

	w.inbound = inbound.New(inbound.Config{
		VerifyClients: w.cfg.VerifyClients, VerifyClientURL: w.cfg.VerifyClientURL,
		DataDir: w.cfg.DataDir, Listen: w.cfg.Listen, STUNListen: w.cfg.STUNListen, APIToken: w.cfg.APIToken,
		TCPWriteTimeout: w.cfg.TCPWriteTimeout, ReadHeaderTimeout: w.cfg.ReadHeaderTimeout,
		FlushInterval: w.cfg.FlushInterval, SweepInterval: w.cfg.SweepInterval,
	}, priv, w.router, w.dispatch, w.metrics)

	w.inbound.Mount = func(e *echo.Echo) {
		control.NewWorkerAPI(app, w.cfg.APIToken, w.Snapshot, w.router, w.dispatch, w.ledger, w.metrics, w.inbound.DERP()).Register(e)
	}

	if err := outbound.NewSupervisor(w.cfg.DataDir, w.Relays, func(id uint) udprelay.Gate { return dispatch.RelayGate{Dispatcher: w.dispatch, UserID: id} }).Enable(app); err != nil {
		return err
	}

	return w.inbound.Enable(app)
}
