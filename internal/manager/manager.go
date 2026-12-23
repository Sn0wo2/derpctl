package manager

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
	"github.com/Sn0wo2/derpctl/internal/hub"
	"github.com/Sn0wo2/derpctl/internal/manager/api"
	"github.com/Sn0wo2/derpctl/internal/manager/api/apply"
	"github.com/Sn0wo2/derpctl/internal/store"
	"github.com/Sn0wo2/derpctl/internal/utils"
	"github.com/labstack/echo/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/spf13/pflag"
	"github.com/veynu/nodus"
	"gorm.io/gorm"
)

const settingAdminToken = "admin_token"
const (
	DefaultListen            = "127.0.0.1:8080"
	DefaultReadHeaderTimeout = 10 * time.Second
	DefaultShutdownTimeout   = 5 * time.Second
)

type ControlConfig struct {
	PullInterval   time.Duration
	RequestTimeout time.Duration
}

func DefaultControlConfig() ControlConfig {
	return ControlConfig{PullInterval: 5 * time.Second, RequestTimeout: 30 * time.Second}
}

type Config struct {
	Listen            string
	DB                string
	AdminToken        string
	MetricsToken      string
	ReadHeaderTimeout time.Duration
	ShutdownTimeout   time.Duration
	hub.Config
	Control ControlConfig
	Version string
}
type Manager struct {
	cfg        Config
	db         *gorm.DB
	hub        *hub.Hub
	listener   net.Listener
	adminToken string
}

func New(cfg Config) *Manager {
	cfg.Listen = cmp.Or(cfg.Listen, DefaultListen)
	cfg.ReadHeaderTimeout = cmp.Or(max(cfg.ReadHeaderTimeout, 0), DefaultReadHeaderTimeout)
	cfg.ShutdownTimeout = cmp.Or(max(cfg.ShutdownTimeout, 0), DefaultShutdownTimeout)
	cfg.Control = ControlConfig{
		PullInterval:   cmp.Or(max(cfg.Control.PullInterval, 0), DefaultControlConfig().PullInterval),
		RequestTimeout: cmp.Or(max(cfg.Control.RequestTimeout, 0), DefaultControlConfig().RequestTimeout),
	}

	return &Manager{cfg: cfg}
}
func (m *Manager) Addr() string { return m.listener.Addr().String() }
func (m *Manager) Enable(app *nodus.Context) error {
	reg, err := app.Require[*prometheus.Registry]()
	if err != nil {
		return err
	}

	db, err := store.Open(app, m.cfg.DB)
	if err != nil {
		return err
	}

	if err := store.Migrate(db); err != nil {
		return err
	}

	adminToken := m.cfg.AdminToken
	if adminToken == "" {
		if adminToken, err = store.GetSetting(db, settingAdminToken); err != nil {
			return err
		}

		if adminToken == "" {
			raw := make([]byte, 24)
			_, _ = rand.Read(raw)

			adminToken = "dctl_a_" + base64.RawURLEncoding.EncodeToString(raw)
			if err := store.SetSetting(db, settingAdminToken, adminToken); err != nil {
				return err
			}

			_ = caelum.Warn("generated admin token (stored in the settings table)", caelum.String("token", adminToken))
		}
	}

	ln, err := (utils.Net{}).Listen(app, m.cfg.Listen)
	if err != nil {
		return err
	}

	m.db, m.listener, m.adminToken = db, ln, adminToken

	m.hub = hub.New(db, reg, m.cfg.Config)
	if err := m.hub.Enable(app); err != nil {
		return err
	}

	if err := (&Control{db: db, hub: m.hub, cfg: m.cfg.Control, running: map[uint]Runner{}}).Enable(app); err != nil {
		return err
	}

	e := api.New(api.Config{
		DB: db, Hub: m.hub, Registry: reg, AdminToken: adminToken,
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

func (m *Manager) EnsureWorker(spec store.Worker) error {
	spec.Name = strings.TrimSpace(spec.Name)

	err := m.db.Transaction(func(tx *gorm.DB) error {
		var worker store.Worker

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
			worker.RelayEnabled, worker.RelayPort = spec.RelayEnabled, spec.RelayPort
			worker.RelayControlURL, worker.RelayHostname = spec.RelayControlURL, spec.RelayHostname
			worker.RelayTags, worker.RelayStatic = spec.RelayTags, spec.RelayStatic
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

	m.hub.Changed()

	return nil
}

func (c *Config) BindFlags(fs *pflag.FlagSet, db string) {
	fs.StringVar(&c.Listen, "listen", DefaultListen, "manager listen address, host:port or unix:/path (plain HTTP, put a TLS reverse proxy in front): REST API, DERP map, metrics")
	fs.StringVar(&c.DB, "db", db, "database DSN, scheme://target (sqlite://path/to/file.db)")
	fs.StringVar(&c.AdminToken, "admin-token", "", "admin API token (generated and stored on first start when empty)")
	fs.StringVar(&c.MetricsToken, "metrics-token", "", "extra bearer token accepted on /metrics (the admin token always works)")
	fs.DurationVar(&c.ReadHeaderTimeout, "manager-read-header-timeout", DefaultReadHeaderTimeout, "maximum time to read manager HTTP request headers")
	fs.DurationVar(&c.ShutdownTimeout, "manager-shutdown-timeout", DefaultShutdownTimeout, "maximum time for graceful manager HTTP shutdown")
	fs.DurationVar(&c.HourlyRetention, "retention-hourly", 14*24*time.Hour, "keep hourly traffic buckets this long")
	fs.DurationVar(&c.DailyRetention, "retention-daily", 730*24*time.Hour, "keep daily traffic buckets this long")
	fs.DurationVar(&c.SessionRetention, "retention-sessions", 30*24*time.Hour, "keep closed connection sessions this long")
	fs.DurationVar(&c.ScheduleInterval, "schedule-interval", 30*time.Second, "interval between quota resets and retention cleanup checks")
	fs.DurationVar(&c.PolicyInterval, "policy-interval", 15*time.Second, "interval between periodic policy recomputations")
	fs.DurationVar(&c.PolicyDebounce, "policy-debounce", 200*time.Millisecond, "delay to coalesce policy changes before recomputing")
	fs.DurationVar(&c.Control.PullInterval, "control-pull-interval", 5*time.Second, "interval between control polls of each worker when nothing changed")
	fs.DurationVar(&c.Control.RequestTimeout, "control-request-timeout", 30*time.Second, "maximum time for each control request to a worker")
}
