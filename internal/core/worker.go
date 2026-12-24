package core

import (
	"cmp"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"time"

	"github.com/Sn0wo2/derpctl/internal/dispatch"
	"github.com/Sn0wo2/derpctl/internal/inbound"
	"github.com/Sn0wo2/derpctl/internal/outbound"
	"github.com/Sn0wo2/derpctl/internal/router"
	"github.com/Sn0wo2/derpctl/internal/stats"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/Sn0wo2/udprelay"
	"github.com/veynu/nodus"
	"tailscale.com/atomicfile"
	"tailscale.com/types/key"
)

type WorkerConfig struct {
	inbound.Config
	DataDir, APIToken, RelayConfigPath, Version string
}

var DefaultWorkerConfig = inbound.Config{
	Listen:            "127.0.0.1:8081",
	FlushInterval:     2 * time.Second,
	SweepInterval:     time.Second,
	TCPWriteTimeout:   2 * time.Second,
	ReadHeaderTimeout: 10 * time.Second,
}

type Worker struct {
	cfg      WorkerConfig
	info     wire.WorkerInfo
	router   *router.Router
	dispatch *dispatch.Dispatcher
	ledger   *stats.Ledger
	inbound.Server
	Relays []outbound.RelayConfig
}

func NewWorker(cfg WorkerConfig) (*Worker, error) {
	if cfg.DataDir == "" {
		return nil, errors.New("data dir is required")
	}

	if cfg.VerifyClientURL != "" {
		u, err := url.Parse(cfg.VerifyClientURL)
		if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Hostname() == "" || u.Fragment != "" {
			return nil, errors.New("verify-client-url requires an HTTP(S) URL")
		}
	}

	cfg.Listen = cmp.Or(cfg.Listen, DefaultWorkerConfig.Listen)
	cfg.FlushInterval = cmp.Or(max(cfg.FlushInterval, 0), DefaultWorkerConfig.FlushInterval)
	cfg.SweepInterval = cmp.Or(max(cfg.SweepInterval, 0), DefaultWorkerConfig.SweepInterval)
	cfg.TCPWriteTimeout = cmp.Or(max(cfg.TCPWriteTimeout, 0), DefaultWorkerConfig.TCPWriteTimeout)
	cfg.ReadHeaderTimeout = cmp.Or(max(cfg.ReadHeaderTimeout, 0), DefaultWorkerConfig.ReadHeaderTimeout)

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

func (w *Worker) Enable(app *nodus.Context) error {
	if err := os.MkdirAll(w.cfg.DataDir, 0o700); err != nil {
		return err
	}

	path := filepath.Join(w.cfg.DataDir, "derp.key")

	var identity struct {
		PrivateKey key.NodePrivate `json:"private_key"`
	}

	data, err := os.ReadFile(path) //nolint:gosec
	switch {
	case errors.Is(err, fs.ErrNotExist):
		identity.PrivateKey = key.NewNode()

		data, err = json.Marshal(identity)
		if err != nil {
			return err
		}

		if err := atomicfile.WriteFile(path, data, 0o600); err != nil {
			return err
		}
	case err != nil:
		return err
	default:
		if err := json.Unmarshal(data, &identity); err != nil {
			return fmt.Errorf("read %s: %w", path, err)
		}

		if identity.PrivateKey.IsZero() {
			return fmt.Errorf("read %s: missing private key", path)
		}
	}

	w.info.PublicKey = identity.PrivateKey.Public().String()

	if w.ledger, err = stats.OpenLedger(app, filepath.Join(w.cfg.DataDir, "ledger.db")); err != nil {
		return err
	}

	w.router = router.New(filepath.Join(w.cfg.DataDir, "policy.json"), app.Active, func() bool { return w.dispatch.Blocked() })
	w.router.RequirePolicy = w.info.VerifyClients && w.cfg.APIToken != ""
	w.dispatch = dispatch.New(app, w.ledger, w.router)
	w.router.Restore(w.dispatch.SnapshotConns(), w.dispatch.Kick)

	w.Server = inbound.Server{Config: w.cfg.Config, Dispatcher: w.dispatch}

	if err := outbound.StartRelays(app, w.cfg.DataDir, w.Relays, func(id uint) udprelay.Gate { return dispatch.RelayGate{Dispatcher: w.dispatch, UserID: id} }); err != nil {
		return err
	}

	return w.Start(app, identity.PrivateKey, w.RegisterAPI)
}
