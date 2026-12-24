package stats

import (
	"cmp"
	"errors"
	"sync"
	"time"

	"github.com/Sn0wo2/caelum"
	"github.com/Sn0wo2/derpctl/internal/common/prom"
	"github.com/Sn0wo2/derpctl/internal/storage"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/prometheus/client_golang/prometheus"
	"gorm.io/gorm"
)

var (
	descPolicyRevision    = prometheus.NewDesc("derpctl_policy_revision", "Current policy revision.", nil, nil)
	descPolicyDevices     = prometheus.NewDesc("derpctl_policy_devices", "Devices admitted by the current policy.", nil, nil)
	descWorkers           = prometheus.NewDesc("derpctl_workers", "Registered workers by state.", []string{"state"}, nil)
	descWorkerUp          = prometheus.NewDesc("derpctl_worker_up", "1 when the worker reported within the last 30 seconds.", []string{"worker"}, nil)
	descWorkerConnections = prometheus.NewDesc("derpctl_worker_connections", "Authenticated DERP connections reported by the worker.", []string{"worker"}, nil)
	descWorkerTraffic     = prometheus.NewDesc("derpctl_worker_traffic_bytes_total", "Ingested DERP bytes per worker.", []string{"worker", "direction"}, nil)
	descUserTraffic       = prometheus.NewDesc("derpctl_user_traffic_bytes_total", "Ingested DERP bytes per user.", []string{"user", "direction"}, nil)
	descDeviceTraffic     = prometheus.NewDesc("derpctl_device_traffic_bytes_total", "Ingested DERP bytes per device.", []string{"device", "user", "direction"}, nil)
)

type ManagerMetrics struct {
	workers []storage.Worker
	users   []storage.User
	devices []storage.Device
}

type MetricsSource interface {
	Metrics() *ManagerMetrics
	LiveByWorker() map[uint][]wire.Conn
	PolicyStats() (revision int64, devices int)
}

type ManagerCollector struct{ Src MetricsSource }

func (ManagerCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{descPolicyRevision, descPolicyDevices, descWorkers, descWorkerUp, descWorkerConnections, descWorkerTraffic, descUserTraffic, descDeviceTraffic} {
		ch <- d
	}
}

func (c ManagerCollector) Collect(ch chan<- prometheus.Metric) {
	rev, count := c.Src.PolicyStats()
	revision, devices := float64(rev), float64(count)

	prom.Emit(ch, descPolicyRevision, prometheus.GaugeValue, revision)
	prom.Emit(ch, descPolicyDevices, prometheus.GaugeValue, devices)

	now := time.Now()
	data := c.Src.Metrics()
	conns := c.Src.LiveByWorker()
	online := 0

	for i := range data.workers {
		w := &data.workers[i]

		up := 0.0
		if w.Online(now) {
			up = 1
			online++
		}

		prom.Emit(ch, descWorkerUp, prometheus.GaugeValue, up, w.Name)
		prom.Emit(ch, descWorkerConnections, prometheus.GaugeValue, float64(len(conns[w.ID])), w.Name)
		prom.Emit(ch, descWorkerTraffic, prometheus.CounterValue, float64(w.TotalUp), w.Name, "up")
		prom.Emit(ch, descWorkerTraffic, prometheus.CounterValue, float64(w.TotalDown), w.Name, "down")
	}

	prom.Emit(ch, descWorkers, prometheus.GaugeValue, float64(online), "online")
	prom.Emit(ch, descWorkers, prometheus.GaugeValue, float64(len(data.workers)-online), "offline")

	taken := make(map[string]struct{})

	owners := make(map[uint]string, len(data.users))
	for i := range data.users {
		u := &data.users[i]
		owners[u.ID] = prom.UniqueLabel(taken, u.Name, u.ID)
		prom.Emit(ch, descUserTraffic, prometheus.CounterValue, float64(u.TotalUp), owners[u.ID], "up")
		prom.Emit(ch, descUserTraffic, prometheus.CounterValue, float64(u.TotalDown), owners[u.ID], "down")
	}

	clear(taken)

	for i := range data.devices {
		d := &data.devices[i]
		label := prom.UniqueLabel(taken, d.Name, d.ID)

		owner := ""
		if d.UserID != nil {
			owner = owners[*d.UserID]
		}

		prom.Emit(ch, descDeviceTraffic, prometheus.CounterValue, float64(d.TotalUp), label, owner, "up")
		prom.Emit(ch, descDeviceTraffic, prometheus.CounterValue, float64(d.TotalDown), label, owner, "down")
	}
}

const metricsTTL = 5 * time.Second

type EngineMetrics struct {
	db    *gorm.DB
	mu    sync.Mutex
	data  *ManagerMetrics
	tried time.Time
}

func NewEngineMetrics(db *gorm.DB) *EngineMetrics { return &EngineMetrics{db: db} }

func (e *EngineMetrics) Metrics() *ManagerMetrics {
	e.mu.Lock()
	defer e.mu.Unlock()

	now := time.Now()
	if e.data != nil && now.Sub(e.tried) < metricsTTL {
		return e.data
	}

	e.tried = now
	next := &ManagerMetrics{}

	err := errors.Join(
		e.db.Select("id", "name", "last_seen_at", "total_up", "total_down").Order("id").Find(&next.workers).Error,
		e.db.Select("id", "name", "total_up", "total_down").Order("id").Find(&next.users).Error,
		e.db.Select("id", "name", "user_id", "total_up", "total_down").Order("id").Find(&next.devices).Error,
	)
	if err != nil {
		_ = caelum.Warn("load metrics snapshot", caelum.Err(err))

		return cmp.Or(e.data, next)
	}

	e.data = next

	return next
}
