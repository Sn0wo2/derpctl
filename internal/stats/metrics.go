package stats

import (
	"github.com/prometheus/client_golang/prometheus"
)

type WorkerMetrics struct {
	relayActive    prometheus.Gauge
	relayAccepted  prometheus.Counter
	relayRejected  prometheus.Counter
	relayLimited   prometheus.Counter
	relayBytes     prometheus.Counter
	reg            *prometheus.Registry
	pending        func() (int64, error)
	collectors     []prometheus.Collector
	connections    prometheus.Gauge
	accepted       prometheus.Counter
	rejected       prometheus.Counter
	kicks          *prometheus.CounterVec
	policyRevision prometheus.Gauge
	policyDevices  prometheus.Gauge
}

var descPending = prometheus.NewDesc("derpctl_worker_ledger_pending_records", "Ledger records not yet acknowledged by the manager.", nil, nil)

func NewWorkerMetrics(reg *prometheus.Registry, traffic func() (int64, int64), pending func() (int64, error)) (*WorkerMetrics, error) {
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
	m := &WorkerMetrics{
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

	bytesUp := func() float64 {
		up, _ := traffic()

		return float64(up)
	}
	bytesDown := func() float64 {
		_, down := traffic()

		return float64(down)
	}

	m.collectors = []prometheus.Collector{
		relayConns, m.relayActive, m.relayLimited, m.relayBytes,
		m.connections, conns, m.kicks, m.policyRevision, m.policyDevices,
		bytesTotal("up", bytesUp),
		bytesTotal("down", bytesDown),
	}

	m.pending = pending
	if err := m.reg.Register(m); err != nil {
		return nil, err
	}

	return m, nil
}

func (m *WorkerMetrics) Describe(ch chan<- *prometheus.Desc) {
	for _, c := range m.collectors {
		c.Describe(ch)
	}

	ch <- descPending
}

func (m *WorkerMetrics) Collect(ch chan<- prometheus.Metric) {
	for _, c := range m.collectors {
		c.Collect(ch)
	}

	n, err := m.pending()
	if err != nil {
		ch <- prometheus.NewInvalidMetric(descPending, err)

		return
	}

	ch <- prometheus.MustNewConstMetric(descPending, prometheus.GaugeValue, float64(n))
}

func (m *WorkerMetrics) Close() error {
	m.reg.Unregister(m)

	return nil
}

func (m *WorkerMetrics) Admitted()            { m.accepted.Inc(); m.connections.Inc() }
func (m *WorkerMetrics) Denied()              { m.rejected.Inc() }
func (m *WorkerMetrics) ConnClosed()          { m.connections.Dec() }
func (m *WorkerMetrics) Kicked(reason string) { m.kicks.WithLabelValues(reason).Inc() }
func (m *WorkerMetrics) Policy(rev int64, n int) {
	m.policyRevision.Set(float64(rev))
	m.policyDevices.Set(float64(n))
}

func (m *WorkerMetrics) RelayPairOpened()               { m.relayActive.Inc(); m.relayAccepted.Inc() }
func (m *WorkerMetrics) RelayPairClosed()               { m.relayActive.Dec() }
func (m *WorkerMetrics) RelayPairRejected()             { m.relayRejected.Inc() }
func (m *WorkerMetrics) RelayLimited()                  { m.relayLimited.Inc() }
func (m *WorkerMetrics) RelayBytes(n int)               { m.relayBytes.Add(float64(n)) }
func (m *WorkerMetrics) Registry() *prometheus.Registry { return m.reg }
