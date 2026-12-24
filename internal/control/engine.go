package control

import (
	"cmp"
	"context"
	"time"

	"github.com/Sn0wo2/derpctl/internal/stats"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/prometheus/client_golang/prometheus"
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
	db       *gorm.DB
	policy   *PolicyEngine
	account  *stats.Accounting
	live     *stats.LiveRegistry
	sched    *stats.Scheduler
	snapshot *stats.EngineMetrics
}

func NewEngine(db *gorm.DB, reg prometheus.Registerer, cfg Config) *Engine {
	cfg = cfg.Normalize()
	e := &Engine{db: db}
	e.live = stats.NewLiveRegistry()
	e.policy = NewPolicyEngine(db, PolicyConfig{PolicyInterval: cfg.PolicyInterval, PolicyDebounce: cfg.PolicyDebounce})
	e.account = stats.NewAccounting(db, stats.AccountingConfig{HourlyRetention: cfg.HourlyRetention, DailyRetention: cfg.DailyRetention}, e.live, e.policy.Changed, reg)
	e.sched = &stats.Scheduler{
		DB: db,
		Config: stats.ScheduleConfig{
			HourlyRetention: cfg.HourlyRetention, DailyRetention: cfg.DailyRetention,
			SessionRetention: cfg.SessionRetention, ScheduleInterval: cfg.ScheduleInterval,
		},
		Live: e.live, Changed: e.policy.Changed,
	}
	e.snapshot = stats.NewEngineMetrics(db)
	reg.MustRegister(stats.ManagerCollector{Src: e})

	return e
}

func (e *Engine) Enable(app *nodus.Context) error {
	if err := app.Go(e.sched.ScheduleLoop); err != nil {
		return err
	}

	return app.Go(e.policy.PolicyLoop)
}

func (e *Engine) Changed() { e.policy.Changed() }
func (e *Engine) Policy(ctx context.Context, id uint) (wire.Policy, <-chan struct{}, error) {
	return e.policy.Policy(ctx, id)
}

func (e *Engine) Published(ctx context.Context) (<-chan struct{}, error) {
	return e.policy.Published(ctx)
}

func (e *Engine) Ingest(ctx context.Context, id uint, addr string, rep *wire.RecordsResponse) (int64, error) {
	return e.account.Ingest(ctx, id, addr, rep)
}
func (e *Engine) LiveByWorker() map[uint][]wire.Conn { return e.live.ByWorker() }
func (e *Engine) Live() []wire.LiveConn              { return e.live.All() }
func (e *Engine) Metrics() *stats.ManagerMetrics     { return e.snapshot.Metrics() }
func (e *Engine) PolicyStats() (int64, int) {
	p := e.policy.pub.Load()
	if p == nil {
		return 0, 0
	}

	seen := map[uint]struct{}{}

	for _, list := range p.devices {
		for _, d := range list {
			seen[d.DeviceID] = struct{}{}
		}
	}

	return p.revision, len(seen)
}
