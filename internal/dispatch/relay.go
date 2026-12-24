package dispatch

import (
	"crypto/rand"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"

	"tailscale.com/types/key"

	"github.com/Sn0wo2/derpctl/internal/transport"
	"github.com/Sn0wo2/derpctl/internal/wire"
)

type RelayPair struct {
	d      *Dispatcher
	mu     sync.Mutex
	closed atomic.Bool
	legs   [2]*transport.Session
}

type RelayGate struct {
	*Dispatcher
	UserID uint
}

func (d RelayGate) OpenRelay(nodes [2]key.NodePublic, addrs [2]netip.AddrPort) transport.Flow {
	now := time.Now().UTC()

	p := &RelayPair{d: d.Dispatcher}
	for i, node := range nodes {
		p.legs[i] = &transport.Session{
			RelayUserID: d.UserID, ID: rand.Text(), Remote: addrs[i].String(), Transport: wire.TransportRelay,
			Started: now, Key: node.String(), Stop: p.Close,
		}
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	if nodes[0] == nodes[1] || nodes[0].IsZero() || nodes[1].IsZero() {
		return nil
	}

	for _, leg := range p.legs {
		if !d.router.Authorize(leg, leg.Key, now) {
			d.metrics.RelayPairRejected()

			return nil
		}
	}

	if d.ledgerBlocked.Load() || !d.app.Begin() {
		return nil
	}

	for _, leg := range p.legs {
		d.conns[leg.ID] = leg
	}

	d.metrics.RelayPairOpened()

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
			p.d.Kick(leg, "expired")

			return false
		}
	}

	if !transport.Allow(n, a.Limits.Load(), b.Limits.Load()) {
		p.d.metrics.RelayLimited()

		return false
	}

	a.Up.Add(int64(n))
	b.Down.Add(int64(n))
	p.d.metrics.RelayBytes(n)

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

	d := p.d
	d.metrics.RelayPairClosed()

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
	go d.Finish(p.legs[:]...)
}
