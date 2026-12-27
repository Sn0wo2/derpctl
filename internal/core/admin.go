package core

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"net"
	"net/http"
	"time"

	"github.com/Sn0wo2/caelum"
	"github.com/Sn0wo2/derpctl/internal/control"
	"github.com/Sn0wo2/derpctl/internal/control/api"
	"github.com/Sn0wo2/derpctl/internal/control/api/apply"
	"github.com/Sn0wo2/derpctl/internal/storage"
	"github.com/Sn0wo2/derpctl/internal/transport"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/labstack/echo/v5"
	"github.com/veynu/nodus"
	"gorm.io/gorm"
)

const settingAdminToken = "admin_token"

const (
	DefaultListen            = "127.0.0.1:8080"
	DefaultReadHeaderTimeout = 10 * time.Second
	DefaultShutdownTimeout   = 5 * time.Second
)

type AdminConfig struct {
	Local             storage.Worker
	Listen            string
	DB                string
	AdminToken        string
	ReadHeaderTimeout time.Duration
	ShutdownTimeout   time.Duration
	control.Config
}

func (w *Worker) StartAdmin(app *nodus.Context) error {
	cfg := w.cfg.Admin
	cfg.Listen = cmp.Or(cfg.Listen, DefaultListen)
	cfg.ReadHeaderTimeout = cmp.Or(max(cfg.ReadHeaderTimeout, 0), DefaultReadHeaderTimeout)
	cfg.ShutdownTimeout = cmp.Or(max(cfg.ShutdownTimeout, 0), DefaultShutdownTimeout)
	cfg.Config = cfg.Normalize()

	database, err := storage.Open(app, cfg.DB)
	if err != nil {
		return err
	}

	if err := storage.Migrate(database); err != nil {
		return err
	}

	adminToken := cfg.AdminToken
	if adminToken == "" {
		if adminToken, err = storage.GetSetting(database, settingAdminToken); err != nil {
			return err
		}

		if adminToken == "" {
			adminToken = "dctl_a_" + rand.Text()
			if err := storage.SetSetting(database, settingAdminToken, adminToken); err != nil {
				return err
			}

			_ = caelum.Warn("generated admin token (stored in the settings table)", caelum.String("token", adminToken))
		}
	}

	ln, err := transport.Listen(app, cfg.Listen)
	if err != nil {
		return err
	}

	w.db = database

	spec := cfg.Local

	var localID uint

	err = w.db.Transaction(func(tx *gorm.DB) error {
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
			worker.HostName, worker.IPv4, worker.IPv6 = spec.HostName, spec.IPv4, spec.IPv6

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
			err = tx.Create(&worker).Error
		} else {
			err = tx.Model(&worker).Select(apply.WorkerColumns).Updates(&worker).Error
		}

		localID = worker.ID

		return err
	})
	if err != nil {
		return err
	}

	w.engine = control.NewEngine(database, cfg.Config, localID, w.Dispatcher)
	if err := w.SyncTailnets(app); err != nil {
		return err
	}

	if err := w.engine.Enable(app); err != nil {
		return err
	}

	flushed := make(chan struct{}, 1)

	if err := app.Go(func(ctx context.Context) error {
		tick := time.NewTicker(w.cfg.FlushInterval)
		defer tick.Stop()

		for {
			select {
			case <-ctx.Done():
				return nil
			case <-tick.C:
				w.Dispatcher.Flush()

				select {
				case flushed <- struct{}{}:
				default:
				}
			}
		}
	}); err != nil {
		return err
	}

	if err := app.Go(func(ctx context.Context) error {
		for ctx.Err() == nil {
			records, err := w.ledger.Read(wire.MaxRecords)
			if err == nil {
				info := w.info
				info.AppliedRevision = w.Dispatcher.Revision()

				var ack int64

				ack, err = w.engine.Ingest(ctx, localID, w.ledger.StreamID, info, records)
				if err == nil && len(records) > 0 && ack > 0 {
					err = w.ledger.Ack(ack)
				}
			}

			if err != nil && ctx.Err() == nil {
				_ = caelum.Warn("local accounting failed", caelum.Err(err))
			} else if len(records) == wire.MaxRecords {
				continue
			}

			select {
			case <-ctx.Done():
			case <-flushed:
			}
		}

		return nil
	}); err != nil {
		return err
	}

	e := api.New(api.Config{
		Source: w.engine, DB: database, AdminToken: adminToken,
		Version: w.cfg.Version, LocalID: localID,
	})

	return app.Go(func(ctx context.Context) error {
		_ = caelum.Info("worker admin API listening", caelum.String("addr", ln.Addr().String()))

		return (echo.StartConfig{
			Listener: ln, HideBanner: true, GracefulTimeout: cfg.ShutdownTimeout,
			BeforeServeFunc: func(s *http.Server) error {
				s.ReadHeaderTimeout = cfg.ReadHeaderTimeout
				s.BaseContext = func(net.Listener) context.Context { return app }

				return nil
			},
		}).Start(ctx, e)
	})
}
