package router

import (
	"crypto/sha256"
	"encoding/hex"
	"sync"
	"time"

	"github.com/Sn0wo2/caelum"
	"github.com/Sn0wo2/derpctl/internal/common"
	"github.com/Sn0wo2/derpctl/internal/transport"
	"github.com/Sn0wo2/derpctl/internal/wire"
)

type Kicker func(*transport.Session, string)

type Device struct {
	wire.DevicePolicy
	limits *transport.Limits
}

func (d Device) Expired(now time.Time) bool {
	return d.ValidUntil != nil && !now.Before(*d.ValidUntil)
}

type Router struct {
	AllowVerifiedUnregistered bool

	verification *wire.Verification
	policyMu     sync.Mutex
	devices      map[string]Device

	revision int64
	active   func() bool
	blocked  func() bool
}

func New(active, blocked func() bool) *Router {
	return &Router{active: active, blocked: blocked}
}

func (r *Router) Revision() int64 {
	r.policyMu.Lock()
	defer r.policyMu.Unlock()

	return r.revision
}

func (r *Router) Expired(c *transport.Session, now time.Time) bool {
	r.policyMu.Lock()
	defer r.policyMu.Unlock()

	d, ok := r.devices[c.Key]

	return ok && d.Expired(now)
}

func (r *Router) Authorize(c *transport.Session, nodeKey string, now time.Time) bool {
	r.policyMu.Lock()
	defer r.policyMu.Unlock()

	d, ok := r.devices[nodeKey]
	if (c.RelayUserID != 0 && c.RelayUserID != d.UserID) || !r.active() || r.blocked() || d.Expired(now) {
		return false
	}

	if !ok {
		verified := r.AllowVerifiedUnregistered && c.Verified && c.Transport != wire.TransportRelay
		if !verified || r.verification == nil {
			return false
		}

		sum := sha256.Sum256([]byte(nodeKey))
		if r.verification.Denied[hex.EncodeToString(sum[:])] {
			return false
		}
	}

	c.Key = nodeKey
	c.Limits.Store(d.limits)
	c.Expiry.Store(d.ValidUntil)

	return true
}

func (r *Router) Update(p wire.Policy, conns map[string]*transport.Session, kick Kicker) {
	r.policyMu.Lock()
	defer r.policyMu.Unlock()

	if p.Revision <= r.revision {
		return
	}

	devices := make(map[string]Device, len(p.Devices))
	for _, d := range p.Devices {
		k, err := common.NormalizeNodeKey(d.NodeKey)
		if err != nil {
			_ = caelum.Warn("policy device skipped", caelum.String("node_key", d.NodeKey), caelum.Err(err))

			continue
		}

		d.NodeKey = k
		devices[k] = Device{DevicePolicy: d}
	}

	r.verification = p.Verification
	old := r.devices
	r.devices, r.revision = devices, p.Revision

	for k, d := range devices {
		if d.RateUpBps <= 0 && d.RateDownBps <= 0 {
			continue
		}

		if d.limits = old[k].limits; d.limits == nil {
			d.limits = new(transport.Limits)
		}

		d.limits.Set(d.RateUpBps, d.RateDownBps)
		devices[k] = d
	}

	now := time.Now()

	for _, c := range conns {
		if c.Key == "" {
			continue
		}

		d, ok := devices[c.Key]
		if !ok && r.AllowVerifiedUnregistered && c.Verified && c.Transport != wire.TransportRelay && p.Verification != nil {
			sum := sha256.Sum256([]byte(c.Key))
			if _, wasManaged := old[c.Key]; !wasManaged && !p.Verification.Denied[hex.EncodeToString(sum[:])] {
				continue
			}
		}

		switch {
		case !ok || (c.RelayUserID != 0 && c.RelayUserID != d.UserID):
			kick(c, "policy")
		case d.Expired(now):
			kick(c, "expired")
		case d.KickSeq > old[c.Key].KickSeq:
			kick(c, "kicked")
		default:
			c.Limits.Store(d.limits)
			c.Expiry.Store(d.ValidUntil)
		}
	}
}
