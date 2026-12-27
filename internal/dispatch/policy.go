package dispatch

import (
	"maps"
	"time"

	"github.com/Sn0wo2/derpctl/internal/transport"
)

type Device struct {
	UserID                 uint
	RateUpBps, RateDownBps int64
	ValidUntil             time.Time
	KickSeq                int64
}

type Policy struct {
	Devices map[string]Device
	Denied  map[string]bool
}

func (d *Dispatcher) Admit(c *transport.Session, nodeKey string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()

	if !d.app.Active() || d.ledgerBlocked.Load() || c.Reason.Load() != nil || d.conns[c.ID] != c {
		return false
	}

	dev, ok := d.policy.Devices[nodeKey]
	if !ok && (!c.Verified || d.policy.Denied == nil || d.policy.Denied[nodeKey]) {
		return false
	}

	if !dev.ValidUntil.IsZero() {
		if !time.Now().Before(dev.ValidUntil) {
			return false
		}

		c.Expiry.Store(&dev.ValidUntil)
	}

	c.Key = nodeKey
	c.Limits.Store(d.limits[nodeKey])

	return true
}

func (d *Dispatcher) UpdatePolicy(policy Policy) int64 {
	d.mu.Lock()
	defer d.mu.Unlock()

	old := d.policy
	if d.revision != 0 && (old.Denied == nil) == (policy.Denied == nil) && maps.Equal(old.Devices, policy.Devices) && maps.Equal(old.Denied, policy.Denied) {
		return 0
	}

	now := time.Now()
	d.revision = max(now.UnixMilli(), d.revision+1)
	d.policy = policy

	for k, limits := range d.limits {
		dev := policy.Devices[k]
		if dev.RateUpBps <= 0 && dev.RateDownBps <= 0 {
			limits.Set(0, 0)
			delete(d.limits, k)
		}
	}

	for k, dev := range policy.Devices {
		if dev.RateUpBps <= 0 && dev.RateDownBps <= 0 {
			continue
		}

		if d.limits[k] == nil {
			d.limits[k] = new(transport.Limits)
		}

		d.limits[k].Set(dev.RateUpBps, dev.RateDownBps)
	}

	for _, c := range d.conns {
		if c.Key == "" {
			continue
		}

		dev, ok := policy.Devices[c.Key]

		prev, managed := old.Devices[c.Key]
		switch {
		case !ok:
			if managed || !c.Verified || policy.Denied == nil || policy.Denied[c.Key] {
				c.Kick("policy")
			}
		case c.RelayUserID != 0 && c.RelayUserID != dev.UserID:
			c.Kick("policy")
		case !dev.ValidUntil.IsZero() && !now.Before(dev.ValidUntil):
			c.Kick("expired")
		case dev.KickSeq > prev.KickSeq:
			c.Kick("kicked")
		default:
			c.Limits.Store(d.limits[c.Key])

			if dev.ValidUntil.IsZero() {
				c.Expiry.Store(nil)
			} else {
				c.Expiry.Store(&dev.ValidUntil)
			}
		}
	}

	return d.revision
}
