package worker

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"time"

	"github.com/Sn0wo2/caelum"
	"tailscale.com/atomicfile"

	"github.com/Sn0wo2/derpctl/internal/logx"
	"github.com/Sn0wo2/derpctl/internal/store"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/Sn0wo2/derpctl/internal/worker/traffic"
)

type device struct {
	wire.DevicePolicy
	limits *traffic.Limits
}

func (d device) expired(now time.Time) bool {
	return d.ValidUntil != nil && !now.Before(*d.ValidUntil)
}

func (w *Worker) restore() {
	var p wire.Policy

	data, err := os.ReadFile(w.policyPath)
	if errors.Is(err, fs.ErrNotExist) {
		return
	}

	if err == nil {
		err = json.Unmarshal(data, &p)
	}

	if err != nil {
		logx.Warn("ignoring unreadable policy cache", caelum.String("path", w.policyPath), caelum.Err(err))

		return
	}

	w.apply(p)
}

func (w *Worker) apply(p wire.Policy) {
	devices := make(map[string]device, len(p.Devices))

	for _, d := range p.Devices {
		k, err := store.NormalizeNodeKey(d.NodeKey)
		if err != nil {
			logx.Warn("policy device skipped", caelum.String("node_key", d.NodeKey), caelum.Err(err))

			continue
		}

		d.NodeKey = k
		devices[k] = device{DevicePolicy: d}
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	old := w.devices
	w.devices, w.info.AppliedRevision = devices, p.Revision

	for k, d := range devices {
		if d.RateUpBps <= 0 && d.RateDownBps <= 0 {
			continue
		}

		if d.limits = old[k].limits; d.limits == nil {
			d.limits = new(traffic.Limits)
		}

		d.limits.Set(d.RateUpBps, d.RateDownBps)
		devices[k] = d
	}

	now := time.Now()

	for _, c := range w.conns {
		if c.Key == "" {
			continue
		}

		switch d, ok := devices[c.Key]; {
		case !ok:
			w.kick(c, "policy")
		case d.expired(now):
			w.kick(c, "expired")
		case d.KickSeq > old[c.Key].KickSeq:
			w.kick(c, "kicked")
		default:
			c.Limits.Store(d.limits)
			c.Expiry.Store(d.ValidUntil)
		}
	}

	w.metrics.policyRevision.Set(float64(p.Revision))
	w.metrics.policyDevices.Set(float64(len(devices)))

	if w.relay != nil {
		w.relay.update(p.Relay)
	}
}

func (w *Worker) update(p wire.Policy) error {
	w.policyMu.Lock()
	defer w.policyMu.Unlock()

	if p.Revision <= w.snapshot().AppliedRevision {
		return nil
	}

	data, err := json.Marshal(p)
	if err != nil {
		return err
	}

	if err := atomicfile.WriteFile(w.policyPath, data, 0o600); err != nil {
		return err
	}

	w.apply(p)

	return nil
}

func (w *Worker) sweep() {
	now := time.Now()

	w.mu.Lock()
	defer w.mu.Unlock()

	for _, c := range w.conns {
		if d, ok := w.devices[c.Key]; ok && d.expired(now) {
			w.kick(c, "expired")
		}
	}
}
