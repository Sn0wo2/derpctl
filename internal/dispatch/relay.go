package dispatch

import (
	"crypto/rand"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Sn0wo2/udprelay"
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

func (d RelayGate) OpenRelay(nodes [2]key.NodePublic, addrs [2]netip.AddrPort) udprelay.Flow {
	if nodes[0] == nodes[1] || nodes[0].IsZero() || nodes[1].IsZero() {
		return nil
	}

	keys := [2]string{nodes[0].String(), nodes[1].String()}

	d.mu.Lock()
	defer d.mu.Unlock()

	now := time.Now().UTC()

	p := &RelayPair{d: d.Dispatcher}
	for i, k := range keys {
		dev, ok := d.policy.Devices[k]
		if !ok || (d.UserID != 0 && dev.UserID != d.UserID) || (!dev.ValidUntil.IsZero() && !now.Before(dev.ValidUntil)) {
			return nil
		}

		leg := &transport.Session{
			RelayUserID: d.UserID, ID: rand.Text(), Remote: addrs[i].String(), Transport: wire.TransportRelay,
			Started: now, Key: k, Stop: p.Close,
		}
		if !dev.ValidUntil.IsZero() {
			leg.Expiry.Store(&dev.ValidUntil)
		}

		leg.Limits.Store(d.limits[k])
		p.legs[i] = leg
	}

	if d.ledgerBlocked.Load() || !d.app.Begin() {
		return nil
	}

	for _, leg := range p.legs {
		d.conns[leg.ID] = leg
	}

	return p
}

func (p *RelayPair) Forward(sender, n int) bool {
	p.mu.Lock()
	defer p.mu.Unlock()

	a, b := p.legs[sender], p.legs[1-sender]
	if p.Closed() {
		return false
	}

	now := time.Now()
	for _, leg := range p.legs {
		if expiry := leg.Expiry.Load(); expiry != nil && !now.Before(*expiry) {
			leg.Kick("expired")

			return false
		}
	}

	if !transport.Allow(n, a.Limits.Load(), b.Limits.Load()) {
		return false
	}

	a.Up.Add(int64(n))
	b.Down.Add(int64(n))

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
	go p.d.Finish(p.legs[:]...)
}
