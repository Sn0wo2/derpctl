package worker

import (
	"github.com/Sn0wo2/derpctl/internal/wire"

	"github.com/prometheus/client_golang/prometheus"
)

type Metrics struct {
	relayActive    prometheus.Gauge
	relayAccepted  prometheus.Counter
	relayRejected  prometheus.Counter
	relayLimited   prometheus.Counter
	relayBytes     prometheus.Counter
	reg            *prometheus.Registry
	collectors     []prometheus.Collector
	connections    prometheus.Gauge
	accepted       prometheus.Counter
	rejected       prometheus.Counter
	kicks          *prometheus.CounterVec
	policyRevision prometheus.Gauge
	policyDevices  prometheus.Gauge
}

func NewMetrics(w *Worker, reg *prometheus.Registry) (*Metrics, error) {
	bytesTotal := func(direction string, value func() float64) prometheus.Collector {
		return prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name:        "derpctl_worker_bytes_total",
			Help:        "DERP stream bytes read from (up) and written to (down) authenticated clients.",
			ConstLabels: prometheus.Labels{"direction": direction},
		}, value)
	}
	conns := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "derpctl_worker_connections_total",
		Help: "DERP connections by admission result.",
	}, []string{"result"})
	relayConns := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "derpctl_worker_relay_sessions_total", Help: "Peer Relay pairs by admission result."}, []string{"result"})
	m := &Metrics{
		relayActive:   prometheus.NewGauge(prometheus.GaugeOpts{Name: "derpctl_worker_relay_active_sessions", Help: "Active Peer Relay pairs."}),
		relayAccepted: relayConns.WithLabelValues("accepted"),
		relayRejected: relayConns.WithLabelValues("rejected"),
		relayLimited:  prometheus.NewCounter(prometheus.CounterOpts{Name: "derpctl_worker_relay_rate_limited_packets_total", Help: "Peer Relay datagrams dropped by rate limits."}),
		relayBytes:    prometheus.NewCounter(prometheus.CounterOpts{Name: "derpctl_worker_relay_bytes_total", Help: "Peer Relay bytes admitted for forwarding, counted once per datagram."}),
		reg:           reg,
		connections: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "derpctl_worker_active_connections",
			Help: "Authenticated DERP connections currently open.",
		}),
		accepted: conns.WithLabelValues("accepted"),
		rejected: conns.WithLabelValues("rejected"),
		kicks: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "derpctl_worker_kicks_total",
			Help: "Connections closed by the worker, by reason.",
		}, []string{"reason"}),
		policyRevision: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "derpctl_worker_policy_revision",
			Help: "Revision of the applied policy.",
		}),
		policyDevices: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "derpctl_worker_policy_devices",
			Help: "Devices admitted by the applied policy.",
		}),
	}

	m.collectors = []prometheus.Collector{
		relayConns, m.relayActive, m.relayLimited, m.relayBytes,
		m.connections, conns, m.kicks, m.policyRevision, m.policyDevices,
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "derpctl_worker_ledger_pending_records",
			Help: "Ledger records not yet acknowledged by the manager.",
		}, func() float64 {
			var n int64

			_ = w.ledger.db.Model(&wire.Record{}).Count(&n).Error

			return float64(n)
		}),
		bytesTotal("up", func() float64 {
			up, _ := w.Traffic()

			return float64(up)
		}),
		bytesTotal("down", func() float64 {
			_, down := w.Traffic()

			return float64(down)
		}),
	}
	if err := m.reg.Register(m); err != nil {
		return nil, err
	}

	return m, nil
}

func (m *Metrics) Describe(ch chan<- *prometheus.Desc) {
	for _, c := range m.collectors {
		c.Describe(ch)
	}
}

func (m *Metrics) Collect(ch chan<- prometheus.Metric) {
	for _, c := range m.collectors {
		c.Collect(ch)
	}
}

func (m *Metrics) Close() error {
	m.reg.Unregister(m)

	return nil
}
