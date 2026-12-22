package syncer

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/Sn0wo2/caelum"
	"github.com/veynu/nodus"
	"gorm.io/gorm"

	"github.com/Sn0wo2/derpctl/internal/logx"
	"github.com/Sn0wo2/derpctl/internal/store"
)

type Config struct {
	PollInterval   time.Duration
	RequestTimeout time.Duration
}

var DefaultConfig = Config{
	PollInterval:   10 * time.Second,
	RequestTimeout: 30 * time.Second,
}

type Result struct {
	UsersCreated       int      `json:"users_created"`
	UsersUpdated       int      `json:"users_updated"`
	DevicesCreated     int      `json:"devices_created"`
	DevicesUpdated     int      `json:"devices_updated"`
	DevicesDeactivated int      `json:"devices_deactivated"`
	Conflicts          int      `json:"conflicts"`
	Warnings           []string `json:"warnings,omitempty"`
}

func (r Result) modified() bool {
	return r.UsersCreated+r.UsersUpdated+r.DevicesCreated+r.DevicesUpdated+r.DevicesDeactivated > 0
}

type Syncer struct {
	cfg Config
	db  *gorm.DB
	app *nodus.Context
}

func New(db *gorm.DB, cfg Config) *Syncer {
	cfg.PollInterval = cmp.Or(max(cfg.PollInterval, 0), DefaultConfig.PollInterval)
	cfg.RequestTimeout = cmp.Or(max(cfg.RequestTimeout, 0), DefaultConfig.RequestTimeout)

	return &Syncer{cfg: cfg, db: db}
}

func (s *Syncer) Enable(app *nodus.Context) error {
	s.app = app

	return app.Go(func(ctx context.Context) error {
		ticker := time.NewTicker(s.cfg.PollInterval)
		defer ticker.Stop()

		attempted := map[uint]time.Time{}

		for {
			s.runDue(ctx, attempted)

			select {
			case <-ctx.Done():
				return nil
			case <-ticker.C:
			}
		}
	})
}

func (s *Syncer) Run(ctx context.Context, id uint, manual bool) (Result, error) {
	db := s.db

	var src store.SyncSource
	if err := db.WithContext(ctx).First(&src, id).Error; err != nil {
		return Result{}, err
	}

	res, err := s.cfg.pull(ctx, db, &src)
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			logx.Warn("source sync failed", caelum.String("source", src.Name), caelum.Err(err))

			failed := db.WithContext(context.WithoutCancel(ctx)).Model(&store.SyncSource{}).Where("id = ?", src.ID).
				UpdateColumn("last_error", err.Error()).Error
			if failed != nil {
				logx.Error("record source sync error", caelum.String("source", src.Name), caelum.Err(failed))
			}
		}

		return Result{}, err
	}

	if res.modified() {
		logx.Info("source synced",
			caelum.String("source", src.Name),
			caelum.Int("users_created", res.UsersCreated),
			caelum.Int("users_updated", res.UsersUpdated),
			caelum.Int("devices_created", res.DevicesCreated),
			caelum.Int("devices_updated", res.DevicesUpdated),
			caelum.Int("devices_deactivated", res.DevicesDeactivated),
		)
	}

	if manual || res.modified() {
		if err := s.app.Emit(SourceChanged{ID: id, Result: res}); err != nil && s.app.Err() == nil {
			logx.Error("source sync notification", caelum.Err(err))
		}
	}

	return res, nil
}

type SourceChanged struct {
	ID     uint
	Result Result
}

func (s *Syncer) runDue(ctx context.Context, attempted map[uint]time.Time) {
	var sources []store.SyncSource
	if err := s.db.WithContext(ctx).Find(&sources).Error; err != nil {
		if ctx.Err() == nil {
			logx.Error("list sync sources", caelum.Err(err))
		}

		return
	}

	for _, src := range sources {
		if ctx.Err() != nil {
			return
		}

		now := time.Now()

		last := attempted[src.ID]
		if src.LastSyncAt != nil && src.LastSyncAt.After(last) {
			last = *src.LastSyncAt
		}

		interval := time.Duration(src.IntervalSec) * time.Second
		if !src.Enabled || src.IntervalSec <= 0 || (!last.IsZero() && now.Sub(last) < interval) {
			continue
		}

		attempted[src.ID] = now

		_, _ = s.Run(ctx, src.ID, false)
	}
}

func (cfg Config) pull(ctx context.Context, db *gorm.DB, src *store.SyncSource) (Result, error) {
	nodes, err := cfg.fetch(ctx, src)
	if err != nil {
		return Result{}, err
	}

	var res Result

	err = db.WithContext(ctx).Transaction(func(tx *gorm.DB) (err error) {
		if res, err = reconcile(tx, src, nodes); err != nil {
			return err
		}

		stats, err := json.Marshal(res)
		if err != nil {
			return err
		}

		update := tx.Model(&store.SyncSource{}).Where("id = ?", src.ID).UpdateColumns(map[string]any{
			"last_sync_at": time.Now().UTC(),
			"last_error":   "",
			"last_stats":   string(stats),
		})
		if update.Error == nil && update.RowsAffected == 0 {
			return fmt.Errorf("source %d was deleted during the sync", src.ID)
		}

		return update.Error
	})
	if err != nil {
		return Result{}, err
	}

	return res, nil
}
