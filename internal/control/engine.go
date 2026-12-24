package control

import (
	"cmp"
	"time"

	"github.com/Sn0wo2/derpctl/internal/stats"
	"github.com/veynu/nodus"
	"gorm.io/gorm"
)

type Config struct {
	HourlyRetention  time.Duration
	DailyRetention   time.Duration
	SessionRetention time.Duration
	ScheduleInterval time.Duration
	PolicyInterval   time.Duration
	PolicyDebounce   time.Duration
}

var DefaultConfig = Config{
	HourlyRetention: 14 * 24 * time.Hour, DailyRetention: 730 * 24 * time.Hour, SessionRetention: 30 * 24 * time.Hour,
	ScheduleInterval: 30 * time.Second, PolicyInterval: 15 * time.Second, PolicyDebounce: 200 * time.Millisecond,
}

func (c Config) Normalize() Config {
	c.HourlyRetention = cmp.Or(max(c.HourlyRetention, 0), DefaultConfig.HourlyRetention)
	c.DailyRetention = cmp.Or(max(c.DailyRetention, 0), DefaultConfig.DailyRetention)
	c.SessionRetention = cmp.Or(max(c.SessionRetention, 0), DefaultConfig.SessionRetention)
	c.ScheduleInterval = cmp.Or(max(c.ScheduleInterval, 0), DefaultConfig.ScheduleInterval)
	c.PolicyInterval = cmp.Or(max(c.PolicyInterval, 0), DefaultConfig.PolicyInterval)
	c.PolicyDebounce = cmp.Or(max(c.PolicyDebounce, 0), DefaultConfig.PolicyDebounce)

	return c
}

type Engine struct {
	*PolicyEngine
	*stats.Accounting
	*stats.LiveRegistry
	sched *stats.Scheduler
}

func NewEngine(db *gorm.DB, cfg Config) *Engine {
	e := &Engine{
		PolicyEngine: &PolicyEngine{db: db, cfg: cfg, dirty: make(chan struct{}, 1)},
		LiveRegistry: new(stats.LiveRegistry),
	}
	e.Accounting = &stats.Accounting{
		DB: db, Registry: e.LiveRegistry, NotifyChange: e.Changed,
		HourlyRetention: cfg.HourlyRetention, DailyRetention: cfg.DailyRetention,
	}
	e.sched = &stats.Scheduler{
		DB: db,
		Config: stats.ScheduleConfig{
			HourlyRetention: cfg.HourlyRetention, DailyRetention: cfg.DailyRetention,
			SessionRetention: cfg.SessionRetention, ScheduleInterval: cfg.ScheduleInterval,
		},
		Live: e.LiveRegistry, Changed: e.Changed,
	}

	return e
}

func (e *Engine) Enable(app *nodus.Context) error {
	if err := app.Go(e.sched.ScheduleLoop); err != nil {
		return err
	}

	return app.Go(e.PolicyLoop)
}
