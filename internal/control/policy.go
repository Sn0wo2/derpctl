package control

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Sn0wo2/caelum"
	"github.com/Sn0wo2/derpctl/internal/storage"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"gorm.io/gorm"
)

type PolicyConfig struct {
	PolicyInterval time.Duration
	PolicyDebounce time.Duration
}

type PolicyEngine struct {
	db        *gorm.DB
	cfg       PolicyConfig
	dirty     chan struct{}
	computeMu sync.Mutex
	pub       atomic.Pointer[Published]
}

func NewPolicyEngine(db *gorm.DB, cfg PolicyConfig) *PolicyEngine {
	return &PolicyEngine{db: db, cfg: cfg, dirty: make(chan struct{}, 1)}
}

func (p *PolicyEngine) Changed() {
	select {
	case p.dirty <- struct{}{}:
	default:
	}
}

type Published struct {
	verification map[uint]*wire.Verification
	revision     int64
	devices      map[uint][]wire.DevicePolicy
	hash         [sha256.Size]byte
	changed      chan struct{}
}
type State struct {
	denied     []string
	workers    []storage.Worker
	candidates []Candidate
	grants     []storage.GroupWorker
	hash       [sha256.Size]byte
}
type Candidate struct {
	wire.DevicePolicy
	GroupID uint `json:"group_id"`
	InGroup bool `json:"in_group"`
}

var (
	policyDeviceColumns = []string{
		"id", "o_auth_node", "o_auth_until", "node_key", "user_id", "active", "banned", "expires_at", "kick_seq",
		"quota_bytes", "quota_mode", "quota_reset", "quota_reset_day", "quota_used_up", "quota_used_down",
		"rate_up_bps", "rate_down_bps",
	}
	policyUserColumns = []string{
		"id", "group_id", "banned", "expires_at", "kick_seq",
		"quota_bytes", "quota_mode", "quota_reset", "quota_reset_day", "quota_used_up", "quota_used_down",
		"rate_up_bps", "rate_down_bps",
	}
)

func (p *PolicyEngine) Policy(ctx context.Context, workerID uint) (wire.Policy, <-chan struct{}, error) {
	pub, err := p.Current(ctx)
	if err != nil {
		return wire.Policy{}, nil, err
	}

	return wire.Policy{Verification: pub.verification[workerID], Revision: pub.revision, Devices: pub.devices[workerID]}, pub.changed, nil
}

func (p *PolicyEngine) Published(ctx context.Context) (<-chan struct{}, error) {
	pub, err := p.Current(ctx)
	if err != nil {
		return nil, err
	}

	return pub.changed, nil
}

func (p *PolicyEngine) Current(ctx context.Context) (*Published, error) {
	if pub := p.pub.Load(); pub != nil {
		return pub, nil
	}

	if err := p.Recompute(ctx); err != nil {
		return nil, err
	}

	return p.pub.Load(), nil
}

func (s *State) Digest() [sha256.Size]byte {
	workers := make([]uint, len(s.workers))
	for i := range s.workers {
		workers[i] = s.workers[i].ID
	}

	slices.Sort(workers)

	grants := slices.Clone(s.grants)
	slices.SortFunc(grants, func(a, b storage.GroupWorker) int {
		return cmp.Or(cmp.Compare(a.WorkerID, b.WorkerID), cmp.Compare(a.GroupID, b.GroupID))
	})

	digest := sha256.New()
	enc := json.NewEncoder(digest)
	_ = errors.Join(enc.Encode(workers), enc.Encode(s.candidates), enc.Encode(grants), enc.Encode(s.denied))

	var sum [sha256.Size]byte
	copy(sum[:], digest.Sum(nil))

	return sum
}

func (s *State) Build() map[uint][]wire.DevicePolicy {
	granted := make(map[uint]map[uint]struct{}, len(s.workers))
	for _, g := range s.grants {
		if granted[g.WorkerID] == nil {
			granted[g.WorkerID] = map[uint]struct{}{}
		}

		granted[g.WorkerID][g.GroupID] = struct{}{}
	}

	devices := make(map[uint][]wire.DevicePolicy, len(s.workers))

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
	}

	return devices
}

func (p *PolicyEngine) Recompute(ctx context.Context) error {
	p.computeMu.Lock()
	defer p.computeMu.Unlock()

	st, err := p.Load(ctx)
	if err != nil {
		return err
	}

	st.hash = st.Digest()

	prev := p.pub.Load()
	if prev != nil && prev.hash == st.hash {
		return nil
	}

	db := p.db.WithContext(ctx)

	var floor int64
	if prev != nil {
		floor = prev.revision
	} else {
		v, err := storage.GetSetting(db, "policy_revision")
		if err != nil {
			return err
		}

		floor, _ = strconv.ParseInt(v, 10, 64)
	}

	rev := max(time.Now().UnixMilli(), floor+1)
	if err := storage.SetSetting(db, "policy_revision", strconv.FormatInt(rev, 10)); err != nil {
		return err
	}

	devices := st.Build()
	v := &wire.Verification{Denied: make(map[string]bool, len(st.denied))}
	for _, k := range st.denied {
		v.Denied[k] = true
	}
	verification := make(map[uint]*wire.Verification, len(devices))
	for id := range devices {
		verification[id] = v
	}
	for _, grant := range st.grants {
		delete(verification, grant.WorkerID)
	}
	p.pub.Store(&Published{verification: verification, revision: rev, devices: devices, hash: st.hash, changed: make(chan struct{})})

	if prev != nil {
		close(prev.changed)
	}

	_ = caelum.Info("policy published", caelum.Int64("revision", rev), caelum.Int("workers", len(devices)))

	return nil
}

func (p *PolicyEngine) Load(ctx context.Context) (*State, error) {
	db := p.db.WithContext(ctx)

	var (
		workers []storage.Worker
		devices []storage.Device
		users   []storage.User
		grants  []storage.GroupWorker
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

	owners := make(map[uint]*storage.User, len(users))
	for i := range users {
		owners[users[i].ID] = &users[i]
	}

	now := time.Now()

	var denied []string
	candidates := make([]Candidate, 0, len(devices))
	for i := range devices {
		d := &devices[i]

		var owner *storage.User
		if d.UserID != nil {
			owner = owners[*d.UserID]
		}

		if !d.Allowed(owner, now) {
			sum := sha256.Sum256([]byte(d.NodeKey))
			denied = append(denied, hex.EncodeToString(sum[:]))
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

	slices.Sort(denied)
	return &State{denied: denied, workers: workers, candidates: candidates, grants: grants}, nil
}

func (p *PolicyEngine) Refresh(ctx context.Context) {
	if err := p.Recompute(ctx); err != nil && ctx.Err() == nil {
		_ = caelum.Error("recompute policy", caelum.Err(err))
	}
}

func (p *PolicyEngine) PolicyLoop(ctx context.Context) error {
	p.Refresh(ctx)

	tick := time.NewTicker(p.cfg.PolicyInterval)
	defer tick.Stop()

	var debounce <-chan time.Time

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-p.dirty:
			if debounce == nil {
				debounce = time.After(p.cfg.PolicyDebounce)
			}
		case <-debounce:
			debounce = nil

			p.Refresh(ctx)
		case <-tick.C:
			p.Refresh(ctx)
		}
	}
}
