// Copyright (c) Tailscale Inc & contributors
// SPDX-License-Identifier: BSD-3-Clause

package udprelay

import (
	"expvar"

	"tailscale.com/util/clientmetric"
	"tailscale.com/util/usermetric"
)

const (
	udp4 = iota
	udp6
)

type forwardedLabel struct {
	In  string `prom:"transport_in"`
	Out string `prom:"transport_out"`
}

type endpointLabel struct {
	State endpointState `prom:"state"`
}

var clientForwarded [2][2]struct {
	packets, bytes *clientmetric.Metric
}

var clientEndpoints = map[endpointState]*clientmetric.Metric{
	endpointConnecting: clientmetric.NewGauge("udprelay_endpoints_connecting"),
	endpointOpen:       clientmetric.NewGauge("udprelay_endpoints_open"),
}

var transports = [...]string{"udp4", "udp6"}

func init() {
	for i, in := range transports {
		for j, out := range transports {
			suffix := "_" + in + "_" + out
			clientForwarded[i][j].packets = clientmetric.NewCounter("udprelay_forwarded_packets" + suffix)
			clientForwarded[i][j].bytes = clientmetric.NewCounter("udprelay_forwarded_bytes" + suffix)
		}
	}
}

type metrics struct {
	forwarded [2][2]struct {
		packets, bytes expvar.Int
	}
	endpoints map[endpointState]*expvar.Int
}

func registerMetrics(reg *usermetric.Registry) *metrics {
	packets := usermetric.NewMultiLabelMapWithRegistry[forwardedLabel](reg, "tailscaled_peer_relay_forwarded_packets_total", "counter", "Number of packets forwarded via Peer Relay")
	bytes := usermetric.NewMultiLabelMapWithRegistry[forwardedLabel](reg, "tailscaled_peer_relay_forwarded_bytes_total", "counter", "Number of bytes forwarded via Peer Relay")
	endpoints := usermetric.NewMultiLabelMapWithRegistry[endpointLabel](reg, "tailscaled_peer_relay_endpoints", "gauge", "Number of allocated Peer Relay endpoints")
	m := &metrics{endpoints: map[endpointState]*expvar.Int{endpointConnecting: {}, endpointOpen: {}}}
	for i, in := range transports {
		for j, out := range transports {
			label := forwardedLabel{in, out}
			packets.Set(label, &m.forwarded[i][j].packets)
			bytes.Set(label, &m.forwarded[i][j].bytes)
		}
	}
	for state, value := range m.endpoints {
		endpoints.Set(endpointLabel{state}, value)
	}
	return m
}

func (m *metrics) updateEndpoint(before, after endpointState) {
	if before == after {
		return
	}
	if before != endpointClosed {
		m.endpoints[before].Add(-1)
		clientEndpoints[before].Add(-1)
	}
	if after != endpointClosed {
		m.endpoints[after].Add(1)
		clientEndpoints[after].Add(1)
	}
}
