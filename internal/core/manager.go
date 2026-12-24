package core

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/Sn0wo2/caelum"
	"github.com/Sn0wo2/derpctl/internal/common/db"
	"github.com/Sn0wo2/derpctl/internal/control"
	"github.com/Sn0wo2/derpctl/internal/control/api"
	"github.com/Sn0wo2/derpctl/internal/control/api/apply"
	"github.com/Sn0wo2/derpctl/internal/outbound"
	"github.com/Sn0wo2/derpctl/internal/storage"
	"github.com/Sn0wo2/derpctl/internal/transport"
	"github.com/labstack/echo/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/veynu/nodus"
	"gorm.io/gorm"
)

const settingAdminToken = "admin_token"

const (
	DefaultListen            = "127.0.0.1:8080"
	DefaultReadHeaderTimeout = 10 * time.Second
	DefaultShutdownTimeout   = 5 * time.Second
)

var DefaultControlConfig = control.ControlConfig{
	PullInterval: 5 * time.Second, RequestTimeout: 30 * time.Second,
}

type ManagerConfig struct {
	Relays            []outbound.RelayConfig
	Listen            string
	DB                string
	AdminToken        string
	MetricsToken      string
	ReadHeaderTimeout time.Duration
	ShutdownTimeout   time.Duration
	control.Config
	Sync    control.ControlConfig
	Version string
}

type Manager struct {
	cfg        ManagerConfig
	db         *gorm.DB
	engine     *control.Engine
	listener   net.Listener
	adminToken string
}

func NewManager(cfg ManagerConfig) *Manager {
	cfg.Listen = cmp.Or(cfg.Listen, DefaultListen)
	cfg.ReadHeaderTimeout = cmp.Or(max(cfg.ReadHeaderTimeout, 0), DefaultReadHeaderTimeout)
	cfg.ShutdownTimeout = cmp.Or(max(cfg.ShutdownTimeout, 0), DefaultShutdownTimeout)
	cfg.Config = cfg.Normalize()
	cfg.Sync = control.ControlConfig{
		PullInterval:   cmp.Or(max(cfg.Sync.PullInterval, 0), DefaultControlConfig.PullInterval),
		RequestTimeout: cmp.Or(max(cfg.Sync.RequestTimeout, 0), DefaultControlConfig.RequestTimeout),
	}

	return &Manager{cfg: cfg}
}

func (m *Manager) Addr() string { return m.listener.Addr().String() }

func (m *Manager) Enable(app *nodus.Context) error {
	reg, err := app.Require[*prometheus.Registry]()
	if err != nil {
		return err
	}

	database, err := db.Open(app, m.cfg.DB)
	if err != nil {
		return err
	}

	if err := storage.Migrate(database); err != nil {
		return err
	}

	adminToken := m.cfg.AdminToken
	if adminToken == "" {
		if adminToken, err = storage.GetSetting(database, settingAdminToken); err != nil {
			return err
		}

		if adminToken == "" {
			raw := make([]byte, 24)
			_, _ = rand.Read(raw)

			adminToken = "dctl_a_" + base64.RawURLEncoding.EncodeToString(raw)
			if err := storage.SetSetting(database, settingAdminToken, adminToken); err != nil {
				return err
			}

			_ = caelum.Warn("generated admin token (stored in the settings table)", caelum.String("token", adminToken))
		}
	}

	ln, err := transport.Listen(app, m.cfg.Listen)
	if err != nil {
		return err
	}

	m.db, m.listener, m.adminToken = database, ln, adminToken

	m.engine = control.NewEngine(database, reg, m.cfg.Config)
	if err := m.engine.Enable(app); err != nil {
		return err
	}

	if err := control.NewControl(database, m.engine, m.cfg.Sync).Enable(app); err != nil {
		return err
	}

	if err := m.SyncTailnets(app); err != nil {
		return err
	}

	e := api.New(api.Config{
		Source: m.engine, DB: database, Registry: reg, AdminToken: adminToken,
		MetricsToken: m.cfg.MetricsToken, Version: m.cfg.Version,
	})

	return app.Go(func(ctx context.Context) error {
		_ = caelum.Info("manager listening", caelum.String("addr", m.Addr()))

		return (echo.StartConfig{
			Listener: ln, HideBanner: true, GracefulTimeout: m.cfg.ShutdownTimeout,
			BeforeServeFunc: func(s *http.Server) error {
				s.ReadHeaderTimeout = m.cfg.ReadHeaderTimeout
				s.BaseContext = func(net.Listener) context.Context { return app }

				return nil
			},
		}).Start(ctx, e)
	})
}

func (m *Manager) EnsureWorker(spec storage.Worker) error {
	spec.Name = strings.TrimSpace(spec.Name)

	err := m.db.Transaction(func(tx *gorm.DB) error {
		var worker storage.Worker

		err := tx.Where("name = ?", spec.Name).Take(&worker).Error

		created := errors.Is(err, gorm.ErrRecordNotFound)
		switch {
		case created:
			worker = spec
			worker.ID = 0
		case err != nil:
			return err
		default:
			worker.APIURL, worker.APIToken = spec.APIURL, spec.APIToken
			worker.HostName, worker.IPv4, worker.IPv6 = spec.HostName, spec.IPv4, spec.IPv6
			worker.CertName = spec.CertName
			worker.STUNPort, worker.DERPPort, worker.CanPort80 = spec.STUNPort, spec.DERPPort, spec.CanPort80
			worker.RegionID = cmp.Or(spec.RegionID, worker.RegionID)
			worker.RegionCode = cmp.Or(spec.RegionCode, worker.RegionCode)
			worker.RegionName = cmp.Or(spec.RegionName, worker.RegionName)
		}

		worker.Enabled = true
		if err := apply.PrepareWorker(tx, &worker); err != nil {
			return err
		}

		if created {
			return tx.Create(&worker).Error
		}

		return tx.Model(&worker).Select(apply.WorkerColumns).Updates(&worker).Error
	})
	if err != nil {
		return err
	}

	m.engine.Changed()

	return nil
}
