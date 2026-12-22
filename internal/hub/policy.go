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
	"gorm.io/gorm"

	"github.com/Sn0wo2/derpctl/internal/logx"
	"github.com/Sn0wo2/derpctl/internal/store"
	"github.com/Sn0wo2/derpctl/internal/wire"
)

type published struct {
	revision int64
	devices  map[uint][]wire.DevicePolicy
	relay    map[uint]*wire.RelayConfig
	hash     [sha256.Size]byte
	changed  chan struct{}
}

func (p *published) forWorker(id uint) wire.Policy {
	return wire.Policy{Revision: p.revision, Devices: p.devices[id], Relay: p.relay[id]}
}

func (h *Hub) Policy(ctx context.Context, workerID uint) (wire.Policy, <-chan struct{}, error) {
	p, err := h.current(ctx)
	if err != nil {
		return wire.Policy{}, nil, err
	}

	return p.forWorker(workerID), p.changed, nil
}

func (h *Hub) Published(ctx context.Context) (<-chan struct{}, error) {
	p, err := h.current(ctx)
	if err != nil {
		return nil, err
	}

	return p.changed, nil
}

func (h *Hub) current(ctx context.Context) (*published, error) {
	if p := h.pub.Load(); p != nil {
		return p, nil
	}

	if err := h.recompute(ctx); err != nil {
		return nil, err
	}

	return h.pub.Load(), nil
}

type state struct {
	workers    []store.Worker
	candidates []candidate
	grants     []store.GroupWorker
	hash       [sha256.Size]byte
}

type relayEntry struct {
	ID    uint             `json:"id"`
	Relay wire.RelayConfig `json:"relay"`
}

func (s *state) digest() [sha256.Size]byte {
	type row struct {
		wire.DevicePolicy
		GroupID uint `json:"group_id"`
		InGroup bool `json:"in_group"`
	}

	rows := make([]row, len(s.candidates))
	for i, c := range s.candidates {
		rows[i] = row{DevicePolicy: c.policy, GroupID: c.groupID, InGroup: c.inGroup}
	}

	relays := make([]relayEntry, len(s.workers))
	for i := range s.workers {
		relays[i] = relayEntry{ID: s.workers[i].ID, Relay: relayConfig(&s.workers[i])}
	}

	slices.SortFunc(relays, func(a, b relayEntry) int { return cmp.Compare(a.ID, b.ID) })

	grants := slices.Clone(s.grants)
	slices.SortFunc(grants, func(a, b store.GroupWorker) int {
		return cmp.Or(cmp.Compare(a.WorkerID, b.WorkerID), cmp.Compare(a.GroupID, b.GroupID))
	})

	digest := sha256.New()
	enc := json.NewEncoder(digest)
	_ = errors.Join(enc.Encode(rows), enc.Encode(relays), enc.Encode(grants))

	var sum [sha256.Size]byte
	copy(sum[:], digest.Sum(nil))

	return sum
}

func relayConfig(w *store.Worker) wire.RelayConfig {
	return wire.RelayConfig{
		Enabled:     w.RelayEnabled,
		Port:        w.RelayPort,
		ControlURL:  w.RelayControlURL,
		Hostname:    w.RelayHostname,
		Tags:        w.RelayTags,
		StaticAddrs: w.RelayStatic,
	}
}

func (s *state) build() (map[uint][]wire.DevicePolicy, map[uint]*wire.RelayConfig) {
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
					shared[j] = s.candidates[j].policy
				}
			}

			allowed = shared
		} else {
			allowed = make([]wire.DevicePolicy, 0, len(s.candidates))

			for _, c := range s.candidates {
				if !c.inGroup {
					continue
				}

				if _, ok := groups[c.groupID]; ok {
					allowed = append(allowed, c.policy)
				}
			}
		}

		devices[w.ID] = allowed

		cfg := relayConfig(w)
		relay[w.ID] = &cfg
	}

	return devices, relay
}

func (h *Hub) recompute(ctx context.Context) error {
	h.computeMu.Lock()
	defer h.computeMu.Unlock()

	st, err := h.load(ctx)
	if err != nil {
		return err
	}

	st.hash = st.digest()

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

	devices, relay := st.build()

	h.pub.Store(&published{
		revision: rev,
		devices:  devices,
		relay:    relay,
		hash:     st.hash,
		changed:  make(chan struct{}),
	})

	if prev != nil {
		close(prev.changed)
	}

	logx.Info("policy published", caelum.Int64("revision", rev), caelum.Int("workers", len(devices)))

	return nil
}

type candidate struct {
	policy  wire.DevicePolicy
	groupID uint
	inGroup bool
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

func (h *Hub) load(ctx context.Context) (*state, error) {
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
	candidates := make([]candidate, 0, len(devices))

	for i := range devices {
		d := &devices[i]

		var owner *store.User
		if d.UserID != nil {
			owner = owners[*d.UserID]
		}

		if !d.Allowed(owner, now) {
			continue
		}

		entry := wire.DevicePolicy{NodeKey: d.NodeKey, DeviceID: d.ID, KickSeq: d.EffectiveKickSeq(owner)}
		entry.RateUpBps, entry.RateDownBps = d.EffectiveRates(owner)

		c := candidate{policy: entry}
		if owner != nil {
			c.policy.UserID = owner.ID

			if owner.GroupID != nil {
				c.groupID, c.inGroup = *owner.GroupID, true
			}
		}

		if until := d.ValidUntil(owner); until != nil {
			utc := until.UTC()
			c.policy.ValidUntil = &utc
		}

		candidates = append(candidates, c)
	}

	slices.SortFunc(candidates, func(a, b candidate) int { return cmp.Compare(a.policy.NodeKey, b.policy.NodeKey) })

	return &state{workers: workers, candidates: candidates, grants: grants}, nil
}

func (h *Hub) refresh(ctx context.Context) {
	if err := h.recompute(ctx); err != nil {
		logFailure(ctx, "recompute policy", err)
	}
}

func (h *Hub) policyLoop(ctx context.Context) error {
	h.refresh(ctx)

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

			h.refresh(ctx)
		case <-tick.C:
			h.refresh(ctx)
		}
	}
}
