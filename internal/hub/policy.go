package hub

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"time"

	"github.com/Sn0wo2/caelum"
	"github.com/Sn0wo2/derpctl/internal/store"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"gorm.io/gorm"
)

type Published struct {
	revision int64
	devices  map[uint][]wire.DevicePolicy
	relay    map[uint]*wire.RelayConfig
	hash     [sha256.Size]byte
	changed  chan struct{}
}
type State struct {
	workers    []store.Worker
	candidates []Candidate
	grants     []store.GroupWorker
	hash       [sha256.Size]byte
}
type RelayEntry struct {
	ID    uint             `json:"id"`
	Relay wire.RelayConfig `json:"relay"`
}
type Candidate struct {
	wire.DevicePolicy
	GroupID uint `json:"group_id"`
	InGroup bool `json:"in_group"`
}

var (
	policyDeviceColumns = []string{
		"id", "node_key", "user_id", "active", "banned", "expires_at", "kick_seq",
		"quota_bytes", "quota_mode", "quota_reset", "quota_reset_day", "quota_used_up", "quota_used_down",
		"rate_up_bps", "rate_down_bps",
	}
	policyUserColumns = []string{
		"id", "group_id", "banned", "expires_at", "kick_seq",
		"quota_bytes", "quota_mode", "quota_reset", "quota_reset_day", "quota_used_up", "quota_used_down",
		"rate_up_bps", "rate_down_bps",
	}
)

func (h *Hub) Policy(ctx context.Context, workerID uint) (wire.Policy, <-chan struct{}, error) {
	p, err := h.Current(ctx)
	if err != nil {
		return wire.Policy{}, nil, err
	}

	return wire.Policy{Revision: p.revision, Devices: p.devices[workerID], Relay: p.relay[workerID]}, p.changed, nil
}

func (h *Hub) Published(ctx context.Context) (<-chan struct{}, error) {
	p, err := h.Current(ctx)
	if err != nil {
		return nil, err
	}

	return p.changed, nil
}

func (h *Hub) Current(ctx context.Context) (*Published, error) {
	if p := h.pub.Load(); p != nil {
		return p, nil
	}

	if err := h.Recompute(ctx); err != nil {
		return nil, err
	}

	return h.pub.Load(), nil
}

func (s *State) Digest() [sha256.Size]byte {
	relays := make([]RelayEntry, len(s.workers))
	for i := range s.workers {
		relays[i] = RelayEntry{ID: s.workers[i].ID, Relay: RelayConfig(&s.workers[i])}
	}

	slices.SortFunc(relays, func(a, b RelayEntry) int { return cmp.Compare(a.ID, b.ID) })

	grants := slices.Clone(s.grants)
	slices.SortFunc(grants, func(a, b store.GroupWorker) int {
		return cmp.Or(cmp.Compare(a.WorkerID, b.WorkerID), cmp.Compare(a.GroupID, b.GroupID))
	})

	digest := sha256.New()
	enc := json.NewEncoder(digest)
	_ = errors.Join(enc.Encode(s.candidates), enc.Encode(relays), enc.Encode(grants))

	var sum [sha256.Size]byte
	copy(sum[:], digest.Sum(nil))

	return sum
}

func RelayConfig(w *store.Worker) wire.RelayConfig {
	return wire.RelayConfig{Enabled: w.RelayEnabled, Port: w.RelayPort, ControlURL: w.RelayControlURL, Hostname: w.RelayHostname, Tags: w.RelayTags, StaticAddrs: w.RelayStatic}
}

func (s *State) Build() (map[uint][]wire.DevicePolicy, map[uint]*wire.RelayConfig) {
	granted := make(map[uint]map[uint]struct{}, len(s.workers))
	for _, g := range s.grants {
		if granted[g.WorkerID] == nil {
			granted[g.WorkerID] = map[uint]struct{}{}
		}

		granted[g.WorkerID][g.GroupID] = struct{}{}
	}

	devices := make(map[uint][]wire.DevicePolicy, len(s.workers))
	relay := make(map[uint]*wire.RelayConfig, len(s.workers))

	var shared []wire.DevicePolicy

	for i := range s.workers {
		w := &s.workers[i]
		groups := granted[w.ID]

		var allowed []wire.DevicePolicy

		if len(groups) == 0 {
			if shared == nil {
				shared = make([]wire.DevicePolicy, len(s.candidates))
				for j := range s.candidates {
					shared[j] = s.candidates[j].DevicePolicy
				}
			}

			allowed = shared
		} else {
			allowed = make([]wire.DevicePolicy, 0, len(s.candidates))
			for _, c := range s.candidates {
				if !c.InGroup {
					continue
				}

				if _, ok := groups[c.GroupID]; ok {
					allowed = append(allowed, c.DevicePolicy)
				}
			}
		}

		devices[w.ID] = allowed
		cfg := RelayConfig(w)
		relay[w.ID] = &cfg
	}

	return devices, relay
}

func (h *Hub) Recompute(ctx context.Context) error {
	h.computeMu.Lock()
	defer h.computeMu.Unlock()

	st, err := h.Load(ctx)
	if err != nil {
		return err
	}

	st.hash = st.Digest()

	prev := h.pub.Load()
	if prev != nil && prev.hash == st.hash {
		return nil
	}

	db := h.db.WithContext(ctx)

	var floor int64
	if prev != nil {
		floor = prev.revision
	} else {
		v, err := store.GetSetting(db, "policy_revision")
		if err != nil {
			return err
		}

		floor, _ = strconv.ParseInt(v, 10, 64)
	}

	rev := max(time.Now().UnixMilli(), floor+1)
	if err := store.SetSetting(db, "policy_revision", strconv.FormatInt(rev, 10)); err != nil {
		return err
	}

	devices, relay := st.Build()
	h.pub.Store(&Published{revision: rev, devices: devices, relay: relay, hash: st.hash, changed: make(chan struct{})})

	if prev != nil {
		close(prev.changed)
	}

	_ = caelum.Info("policy published", caelum.Int64("revision", rev), caelum.Int("workers", len(devices)))

	return nil
}

func (h *Hub) Load(ctx context.Context) (*State, error) {
	db := h.db.WithContext(ctx)

	var (
		workers []store.Worker
		devices []store.Device
		users   []store.User
		grants  []store.GroupWorker
	)

	err := db.Transaction(func(tx *gorm.DB) error {
		return errors.Join(
			tx.Find(&workers).Error,
			tx.Select(policyDeviceColumns).Find(&devices).Error,
			tx.Select(policyUserColumns).Find(&users).Error,
			tx.Find(&grants).Error,
		)
	})
	if err != nil {
		return nil, err
	}

	owners := make(map[uint]*store.User, len(users))
	for i := range users {
		owners[users[i].ID] = &users[i]
	}

	now := time.Now()

	candidates := make([]Candidate, 0, len(devices))
	for i := range devices {
		d := &devices[i]

		var owner *store.User
		if d.UserID != nil {
			owner = owners[*d.UserID]
		}

		if !d.Allowed(owner, now) {
			continue
		}

		kick := d.KickSeq
		up, down := d.RateUpBps, d.RateDownBps

		if owner != nil {
			kick += owner.KickSeq

			if up <= 0 {
				up = owner.RateUpBps
			}

			if down <= 0 {
				down = owner.RateDownBps
			}
		}

		entry := wire.DevicePolicy{
			NodeKey: d.NodeKey, DeviceID: d.ID, KickSeq: kick, RateUpBps: max(up, 0), RateDownBps: max(down, 0),
		}

		c := Candidate{DevicePolicy: entry}
		if owner != nil {
			c.UserID = owner.ID
			if owner.GroupID != nil {
				c.GroupID, c.InGroup = *owner.GroupID, true
			}
		}

		if until := d.ValidUntil(owner); until != nil {
			utc := until.UTC()
			c.ValidUntil = &utc
		}

		candidates = append(candidates, c)
	}

	slices.SortFunc(candidates, func(a, b Candidate) int { return cmp.Compare(a.NodeKey, b.NodeKey) })

	return &State{workers: workers, candidates: candidates, grants: grants}, nil
}

func (h *Hub) Refresh(ctx context.Context) {
	if err := h.Recompute(ctx); err != nil && ctx.Err() == nil {
		_ = caelum.Error("recompute policy", caelum.Err(err))
	}
}

func (h *Hub) PolicyLoop(ctx context.Context) error {
	h.Refresh(ctx)

	tick := time.NewTicker(h.cfg.PolicyInterval)
	defer tick.Stop()

	var debounce <-chan time.Time

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-h.dirty:
			if debounce == nil {
				debounce = time.After(h.cfg.PolicyDebounce)
			}
		case <-debounce:
			debounce = nil

			h.Refresh(ctx)
		case <-tick.C:
			h.Refresh(ctx)
		}
	}
}
