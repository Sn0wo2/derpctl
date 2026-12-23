package worker

import (
	"crypto/rand"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"

	"tailscale.com/types/key"

	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/Sn0wo2/derpctl/internal/worker/traffic"
)

type RelayPair struct {
	w      *Worker
	mu     sync.Mutex
	closed atomic.Bool
	legs   [2]*traffic.Session
}

func (w *Worker) OpenRelay(nodes [2]key.NodePublic, addrs [2]netip.AddrPort) traffic.Flow {
	now := time.Now().UTC()

	p := &RelayPair{w: w}
	for i, node := range nodes {
		p.legs[i] = &traffic.Session{
			ID:        rand.Text(),
			Remote:    addrs[i].String(),
			Transport: wire.TransportRelay,
			Started:   now,
			Key:       node.String(),
			Stop:      p.Close,
		}
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	if nodes[0] == nodes[1] || nodes[0].IsZero() || nodes[1].IsZero() {
		return nil
	}

	for _, leg := range p.legs {
		if !w.Authorize(leg, leg.Key, now) {
			w.metrics.relayRejected.Inc()

			return nil
		}
	}

	if !w.app.Begin() {
		return nil
	}

	for _, leg := range p.legs {
		w.conns[leg.ID] = leg
	}

	w.metrics.relayActive.Inc()
	w.metrics.relayAccepted.Inc()

	return p
}

func (p *RelayPair) Forward(sender, n int) bool {
	p.mu.Lock()
	defer p.mu.Unlock()

	a, b := p.legs[sender], p.legs[1-sender]
	if p.closed.Load() || p.legs[0].Reason.Load() != nil || p.legs[1].Reason.Load() != nil {
		return false
	}

	now := time.Now()
	for _, leg := range p.legs {
		if expiry := leg.Expiry.Load(); expiry != nil && !now.Before(*expiry) {
			p.w.Kick(leg, "expired")

			return false
		}
	}

	if !traffic.Allow(n, a.Limits.Load(), b.Limits.Load()) {
		p.w.metrics.relayLimited.Inc()

		return false
	}

	a.Up.Add(int64(n))
	b.Down.Add(int64(n))
	p.w.metrics.relayBytes.Add(float64(n))

	return true
}

func (p *RelayPair) Closed() bool {
	return p.closed.Load() || p.legs[0].Reason.Load() != nil || p.legs[1].Reason.Load() != nil
}

func (p *RelayPair) Close() {
	if !p.closed.CompareAndSwap(false, true) {
		return
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	w := p.w
	w.metrics.relayActive.Dec()

	reason := "closed"

	for _, leg := range p.legs {
		if why := leg.Reason.Load(); why != nil {
			reason = *why

			break
		}
	}

	for _, leg := range p.legs {
		leg.Reason.CompareAndSwap(nil, &reason)
	}
	go w.Finish(p.legs[:]...)
}
