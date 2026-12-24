package router

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"sync"
	"time"

	"github.com/Sn0wo2/caelum"
	nodekey "github.com/Sn0wo2/derpctl/internal/common/key"
	"github.com/Sn0wo2/derpctl/internal/stats"
	"github.com/Sn0wo2/derpctl/internal/transport"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"tailscale.com/atomicfile"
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
	RequirePolicy bool
	verification  *wire.Verification
	policyMu      sync.Mutex
	devices       map[string]Device
	policyPath    string
	revision      int64
	metrics       *stats.WorkerMetrics
	active        func() bool
	blocked       func() bool
}

func New(policyPath string, m *stats.WorkerMetrics, active, blocked func() bool) *Router {
	return &Router{policyPath: policyPath, metrics: m, active: active, blocked: blocked}
}

func (r *Router) Revision() int64 {
	r.policyMu.Lock()
	defer r.policyMu.Unlock()

	return r.revision
}

func (r *Router) Restore(conns map[string]*transport.Session, kick Kicker) {
	var p wire.Policy

	data, err := os.ReadFile(r.policyPath)
	if errors.Is(err, fs.ErrNotExist) {
		return
	}

	if err == nil {
		err = json.Unmarshal(data, &p)
	}

	if err != nil {
		_ = caelum.Warn("ignoring unreadable policy cache", caelum.String("path", r.policyPath), caelum.Err(err))

		return
	}

	r.policyMu.Lock()
	defer r.policyMu.Unlock()

	r.apply(p, conns, kick)
	if r.RequirePolicy && p.Verification == nil {
		r.revision = 0
	}
}

func (r *Router) Apply(p wire.Policy, conns map[string]*transport.Session, kick Kicker) {
	r.policyMu.Lock()
	defer r.policyMu.Unlock()

	r.apply(p, conns, kick)
}

func (r *Router) Update(p wire.Policy, conns map[string]*transport.Session, kick Kicker) error {
	r.policyMu.Lock()
	defer r.policyMu.Unlock()

	if p.Revision <= r.revision {
		return nil
	}

	data, err := json.Marshal(p)
	if err != nil {
		return err
	}

	if err := atomicfile.WriteFile(r.policyPath, data, 0o600); err != nil {
		return err
	}

	r.apply(p, conns, kick)

	return nil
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

	if !ok && (r.revision != 0 || r.RequirePolicy) {
		if !c.Verified || r.verification == nil {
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

func (r *Router) apply(p wire.Policy, conns map[string]*transport.Session, kick Kicker) {
	devices := make(map[string]Device, len(p.Devices))
	for _, d := range p.Devices {
		k, err := nodekey.Normalize(d.NodeKey)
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
		if !ok && c.Verified && p.Verification != nil {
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

	r.metrics.Policy(p.Revision, len(devices))
}
