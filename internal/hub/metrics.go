package hub

import (
	"cmp"
	"errors"
	"time"

	"github.com/Sn0wo2/caelum"
	"github.com/Sn0wo2/derpctl/internal/store"
	"github.com/Sn0wo2/derpctl/internal/utils"
	"github.com/prometheus/client_golang/prometheus"
)

const metricsTTL = 5 * time.Second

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

type Metrics struct {
	workers []store.Worker
	users   []store.User
	devices []store.Device
}

type Collector struct{ h *Hub }

func (Collector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{descPolicyRevision, descPolicyDevices, descWorkers, descWorkerUp, descWorkerConnections, descWorkerTraffic, descUserTraffic, descDeviceTraffic} {
		ch <- d
	}
}

func (c Collector) Collect(ch chan<- prometheus.Metric) {
	var revision, devices float64
	if p := c.h.pub.Load(); p != nil {
		revision = float64(p.revision)
		seen := map[uint]struct{}{}

		for _, list := range p.devices {
			for _, d := range list {
				seen[d.DeviceID] = struct{}{}
			}
		}

		devices = float64(len(seen))
	}

	utils.Prom{}.Emit(ch, descPolicyRevision, prometheus.GaugeValue, revision)
	utils.Prom{}.Emit(ch, descPolicyDevices, prometheus.GaugeValue, devices)

	now := time.Now()
	data := c.h.Metrics()
	conns := c.h.LiveByWorker()
	online := 0

	for i := range data.workers {
		w := &data.workers[i]

		up := 0.0
		if w.Online(now) {
			up = 1
			online++
		}

		utils.Prom{}.Emit(ch, descWorkerUp, prometheus.GaugeValue, up, w.Name)
		utils.Prom{}.Emit(ch, descWorkerConnections, prometheus.GaugeValue, float64(len(conns[w.ID])), w.Name)
		utils.Prom{}.Emit(ch, descWorkerTraffic, prometheus.CounterValue, float64(w.TotalUp), w.Name, "up")
		utils.Prom{}.Emit(ch, descWorkerTraffic, prometheus.CounterValue, float64(w.TotalDown), w.Name, "down")
	}

	utils.Prom{}.Emit(ch, descWorkers, prometheus.GaugeValue, float64(online), "online")
	utils.Prom{}.Emit(ch, descWorkers, prometheus.GaugeValue, float64(len(data.workers)-online), "offline")

	taken := make(map[string]struct{})

	owners := make(map[uint]string, len(data.users))
	for i := range data.users {
		u := &data.users[i]
		owners[u.ID] = (utils.Prom{}).UniqueLabel(taken, u.Name, u.ID)
		utils.Prom{}.Emit(ch, descUserTraffic, prometheus.CounterValue, float64(u.TotalUp), owners[u.ID], "up")
		utils.Prom{}.Emit(ch, descUserTraffic, prometheus.CounterValue, float64(u.TotalDown), owners[u.ID], "down")
	}

	clear(taken)

	for i := range data.devices {
		d := &data.devices[i]
		label := (utils.Prom{}).UniqueLabel(taken, d.Name, d.ID)

		owner := ""
		if d.UserID != nil {
			owner = owners[*d.UserID]
		}

		utils.Prom{}.Emit(ch, descDeviceTraffic, prometheus.CounterValue, float64(d.TotalUp), label, owner, "up")
		utils.Prom{}.Emit(ch, descDeviceTraffic, prometheus.CounterValue, float64(d.TotalDown), label, owner, "down")
	}
}

func (h *Hub) Metrics() *Metrics {
	h.metricsMu.Lock()
	defer h.metricsMu.Unlock()

	now := time.Now()
	if h.metricsData != nil && now.Sub(h.metricsTried) < metricsTTL {
		return h.metricsData
	}

	h.metricsTried = now
	next := &Metrics{}

	err := errors.Join(
		h.db.Select("id", "name", "last_seen_at", "total_up", "total_down").Order("id").Find(&next.workers).Error,
		h.db.Select("id", "name", "total_up", "total_down").Order("id").Find(&next.users).Error,
		h.db.Select("id", "name", "user_id", "total_up", "total_down").Order("id").Find(&next.devices).Error,
	)
	if err != nil {
		_ = caelum.Warn("load metrics snapshot", caelum.Err(err))

		return cmp.Or(h.metricsData, next)
	}

	h.metricsData = next

	return next
}
