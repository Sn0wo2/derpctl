package manager

import (
	"cmp"
	"context"
	"errors"
	"net"
	"net/http"
	"time"

	"github.com/Sn0wo2/caelum"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/veynu/nodus"
	"gorm.io/gorm"

	"github.com/Sn0wo2/derpctl/internal/control"
	"github.com/Sn0wo2/derpctl/internal/hub"
	"github.com/Sn0wo2/derpctl/internal/logx"
	"github.com/Sn0wo2/derpctl/internal/netx"
	"github.com/Sn0wo2/derpctl/internal/store"
	"github.com/Sn0wo2/derpctl/internal/syncer"
)

const (
	settingAdminToken = "admin_token"

	DefaultListen = "127.0.0.1:8080"

	DefaultReadHeaderTimeout = 10 * time.Second
	DefaultShutdownTimeout   = 5 * time.Second
	DefaultManualSyncTimeout = 60 * time.Second
)

type Config struct {
	Listen            string
	DB                string
	AdminToken        string
	MetricsToken      string
	ReadHeaderTimeout time.Duration
	ShutdownTimeout   time.Duration
	ManualSyncTimeout time.Duration
	hub.Config
	Control control.Config
	Sync    syncer.Config
	Version string
}

type Manager struct {
	cfg        Config
	db         *gorm.DB
	hub        *hub.Hub
	syncer     *syncer.Syncer
	listener   net.Listener
	adminToken string
}

func New(cfg Config) *Manager {
	if cfg.Listen == "" {
		cfg.Listen = DefaultListen
	}

	cfg.ReadHeaderTimeout = cmp.Or(max(cfg.ReadHeaderTimeout, 0), DefaultReadHeaderTimeout)
	cfg.ShutdownTimeout = cmp.Or(max(cfg.ShutdownTimeout, 0), DefaultShutdownTimeout)
	cfg.ManualSyncTimeout = cmp.Or(max(cfg.ManualSyncTimeout, 0), DefaultManualSyncTimeout)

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

	adminToken, err := resolveAdminToken(db, m.cfg.AdminToken)
	if err != nil {
		return err
	}

	ln, err := netx.Listen(app, m.cfg.Listen)
	if err != nil {
		return err
	}

	m.db, m.listener, m.adminToken = db, ln, adminToken
	m.hub = hub.New(db, reg, m.cfg.Config)
	m.syncer = syncer.New(db, m.cfg.Sync)

	reg.MustRegister(newSyncCollector(db))

	if err := m.hub.Enable(app); err != nil {
		return err
	}

	if err := m.syncer.Enable(app); err != nil {
		return err
	}

	if err := control.New(db, m.hub, m.cfg.Control).Enable(app); err != nil {
		return err
	}

	mux := http.NewServeMux()
	mux.Handle("/api/v1/", m.apiHandler())
	mux.Handle("/derpmap/", m.derpmapHandler())
	mux.Handle("/metrics", m.authorize(promhttp.HandlerFor(reg, promhttp.HandlerOpts{}), m.cfg.MetricsToken))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })

	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: m.cfg.ReadHeaderTimeout,
		BaseContext:       func(net.Listener) context.Context { return app },
	}

	if err := app.Go(func(ctx context.Context) error {
		<-ctx.Done()

		shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), m.cfg.ShutdownTimeout)
		defer cancel()

		if srv.Shutdown(shutdown) != nil {
			return srv.Close()
		}

		return nil
	}); err != nil {
		return err
	}

	return app.Go(func(context.Context) error {
		logx.Info("manager listening", caelum.String("addr", m.Addr()))

		if err := srv.Serve(m.listener); !errors.Is(err, http.ErrServerClosed) {
			return err
		}

		return nil
	})
}

func resolveAdminToken(db *gorm.DB, configured string) (string, error) {
	if configured != "" {
		return configured, nil
	}

	token, err := store.GetSetting(db, settingAdminToken)
	if err != nil || token != "" {
		return token, err
	}

	token = randomToken("dctl_a_")
	if err := store.SetSetting(db, settingAdminToken, token); err != nil {
		return "", err
	}

	logx.Warn("generated admin token (stored in the settings table)", caelum.String("token", token))

	return token, nil
}
