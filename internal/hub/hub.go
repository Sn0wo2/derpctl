package hub

import (
	"cmp"
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Sn0wo2/caelum"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/veynu/nodus"
	"gorm.io/gorm"

	"github.com/Sn0wo2/derpctl/internal/logx"
	"github.com/Sn0wo2/derpctl/internal/syncer"
	"github.com/Sn0wo2/derpctl/internal/wire"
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
	HourlyRetention:  14 * 24 * time.Hour,
	DailyRetention:   730 * 24 * time.Hour,
	SessionRetention: 30 * 24 * time.Hour,
	ScheduleInterval: 30 * time.Second,
	PolicyInterval:   15 * time.Second,
	PolicyDebounce:   200 * time.Millisecond,
}

type Hub struct {
	db  *gorm.DB
	cfg Config

	dirty     chan struct{}
	computeMu sync.Mutex
	pub       atomic.Pointer[published]

	workerLocks [64]sync.Mutex

	liveMu sync.Mutex
	live   map[uint]liveSet

	metricsMu    sync.Mutex
	metricsData  *metricsSnapshot
	metricsTried time.Time

	records    *prometheus.CounterVec
	duplicates prometheus.Counter
}

func New(db *gorm.DB, reg prometheus.Registerer, cfg Config) *Hub {
	cfg.HourlyRetention = cmp.Or(max(cfg.HourlyRetention, 0), DefaultConfig.HourlyRetention)
	cfg.DailyRetention = cmp.Or(max(cfg.DailyRetention, 0), DefaultConfig.DailyRetention)
	cfg.SessionRetention = cmp.Or(max(cfg.SessionRetention, 0), DefaultConfig.SessionRetention)
	cfg.ScheduleInterval = cmp.Or(max(cfg.ScheduleInterval, 0), DefaultConfig.ScheduleInterval)
	cfg.PolicyInterval = cmp.Or(max(cfg.PolicyInterval, 0), DefaultConfig.PolicyInterval)
	cfg.PolicyDebounce = cmp.Or(max(cfg.PolicyDebounce, 0), DefaultConfig.PolicyDebounce)

	h := &Hub{
		db:    db,
		cfg:   cfg,
		dirty: make(chan struct{}, 1),
		live:  map[uint]liveSet{},
		records: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "derpctl_ingest_records_total",
			Help: "Ledger records applied by the hub, by kind.",
		}, []string{"kind"}),
		duplicates: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "derpctl_ingest_duplicate_records_total",
			Help: "Ledger records ignored because their sequence number was already applied.",
		}),
	}

	h.records.WithLabelValues(wire.KindTraffic)
	h.records.WithLabelValues(wire.KindSession)
	reg.MustRegister(h.records, h.duplicates, collector{h})

	return h
}

func (h *Hub) Changed() {
	select {
	case h.dirty <- struct{}{}:
	default:
	}
}

func (h *Hub) Enable(app *nodus.Context) error {
	if _, err := app.Listen(func(syncer.SourceChanged) error {
		h.Changed()

		return nil
	}); err != nil {
		return err
	}

	if err := app.Go(h.scheduleLoop); err != nil {
		return err
	}

	return app.Go(h.policyLoop)
}

func logFailure(ctx context.Context, msg string, err error) {
	if ctx.Err() == nil {
		logx.Error(msg, caelum.Err(err))
	}
}
