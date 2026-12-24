package control

import (
	"cmp"
	"slices"
	"time"

	"github.com/Sn0wo2/derpctl/internal/dispatch"
	"github.com/Sn0wo2/derpctl/internal/stats"
	"github.com/Sn0wo2/derpctl/internal/wire"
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

	sched *stats.Scheduler
}

func NewEngine(db *gorm.DB, cfg Config, workerID uint, dispatcher *dispatch.Dispatcher) *Engine {
	e := &Engine{
		PolicyEngine: &PolicyEngine{db: db, cfg: cfg, workerID: workerID, dispatch: dispatcher, dirty: make(chan struct{}, 1)},
	}
	e.Accounting = &stats.Accounting{
		DB: db, NotifyChange: e.Changed,
		HourlyRetention: cfg.HourlyRetention, DailyRetention: cfg.DailyRetention,
	}
	e.sched = &stats.Scheduler{
		DB: db,
		Config: stats.ScheduleConfig{
			HourlyRetention: cfg.HourlyRetention, DailyRetention: cfg.DailyRetention,
			SessionRetention: cfg.SessionRetention, ScheduleInterval: cfg.ScheduleInterval,
		},
		Changed: e.Changed,
	}

	return e
}

func (e *Engine) Enable(app *nodus.Context) error {
	if err := e.Recompute(app); err != nil {
		return err
	}

	if err := app.Go(e.sched.ScheduleLoop); err != nil {
		return err
	}

	return app.Go(e.PolicyLoop)
}

func (e *Engine) Live() []wire.LiveConn {
	conns := e.dispatch.LiveConns()
	slices.SortFunc(conns, func(a, b wire.Conn) int { return cmp.Or(a.StartedAt.Compare(b.StartedAt), cmp.Compare(a.ID, b.ID)) })

	out := make([]wire.LiveConn, len(conns))
	for i, c := range conns {
		out[i] = wire.LiveConn{WorkerID: e.workerID, Conn: c}
	}

	return out
}
