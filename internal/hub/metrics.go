package hub

import (
	"cmp"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/Sn0wo2/caelum"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/Sn0wo2/derpctl/internal/logx"
	"github.com/Sn0wo2/derpctl/internal/store"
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

type metricsSnapshot struct {
	workers []store.Worker
	users   []store.User
	devices []store.Device
}

type collector struct{ h *Hub }

func (collector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{
		descPolicyRevision, descPolicyDevices, descWorkers, descWorkerUp, descWorkerConnections,
		descWorkerTraffic, descUserTraffic, descDeviceTraffic,
	} {
		ch <- d
	}
}

func (c collector) Collect(ch chan<- prometheus.Metric) {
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

	emit(ch, descPolicyRevision, prometheus.GaugeValue, revision)
	emit(ch, descPolicyDevices, prometheus.GaugeValue, devices)

	now := time.Now()
	data := c.h.metrics()
	conns := c.h.liveByWorker()
	online := 0

	for i := range data.workers {
		w := &data.workers[i]
		up := 0.0

		if w.Online(now) {
			up = 1
			online++
		}

		emit(ch, descWorkerUp, prometheus.GaugeValue, up, w.Name)
		emit(ch, descWorkerConnections, prometheus.GaugeValue, float64(len(conns[w.ID])), w.Name)
		emit(ch, descWorkerTraffic, prometheus.CounterValue, float64(w.TotalUp), w.Name, "up")
		emit(ch, descWorkerTraffic, prometheus.CounterValue, float64(w.TotalDown), w.Name, "down")
	}

	emit(ch, descWorkers, prometheus.GaugeValue, float64(online), "online")
	emit(ch, descWorkers, prometheus.GaugeValue, float64(len(data.workers)-online), "offline")

	taken := make(map[string]struct{})
	owners := make(map[uint]string, len(data.users))

	for i := range data.users {
		u := &data.users[i]
		owners[u.ID] = uniqueLabel(taken, u.Name, u.ID)

		emit(ch, descUserTraffic, prometheus.CounterValue, float64(u.TotalUp), owners[u.ID], "up")
		emit(ch, descUserTraffic, prometheus.CounterValue, float64(u.TotalDown), owners[u.ID], "down")
	}

	clear(taken)

	for i := range data.devices {
		d := &data.devices[i]
		label := uniqueLabel(taken, d.Name, d.ID)

		owner := ""
		if d.UserID != nil {
			owner = owners[*d.UserID]
		}

		emit(ch, descDeviceTraffic, prometheus.CounterValue, float64(d.TotalUp), label, owner, "up")
		emit(ch, descDeviceTraffic, prometheus.CounterValue, float64(d.TotalDown), label, owner, "down")
	}
}

func (h *Hub) metrics() *metricsSnapshot {
	h.metricsMu.Lock()
	defer h.metricsMu.Unlock()

	now := time.Now()
	if h.metricsData != nil && now.Sub(h.metricsTried) < metricsTTL {
		return h.metricsData
	}

	h.metricsTried = now
	next := &metricsSnapshot{}

	err := errors.Join(
		h.db.Select("id", "name", "last_seen_at", "total_up", "total_down").Order("id").Find(&next.workers).Error,
		h.db.Select("id", "name", "total_up", "total_down").Order("id").Find(&next.users).Error,
		h.db.Select("id", "name", "user_id", "total_up", "total_down").Order("id").Find(&next.devices).Error,
	)
	if err != nil {
		logx.Warn("load metrics snapshot", caelum.Err(err))

		return cmp.Or(h.metricsData, next)
	}

	h.metricsData = next

	return next
}

func emit(ch chan<- prometheus.Metric, desc *prometheus.Desc, kind prometheus.ValueType, value float64, labels ...string) {
	ch <- prometheus.MustNewConstMetric(desc, kind, value, labels...)
}

func uniqueLabel(taken map[string]struct{}, name string, id uint) string {
	suffix := "#" + strconv.FormatUint(uint64(id), 10)

	label := strings.ToValidUTF8(name, "")
	if label == "" {
		label = suffix
	}

	for {
		if _, dup := taken[label]; !dup {
			taken[label] = struct{}{}

			return label
		}

		label += suffix
	}
}
