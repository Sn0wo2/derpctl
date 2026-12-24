package control

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/Sn0wo2/caelum"
	"github.com/Sn0wo2/derpctl/internal/dispatch"
	"github.com/Sn0wo2/derpctl/internal/storage"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"gorm.io/gorm"
)

type PolicyEngine struct {
	db       *gorm.DB
	cfg      Config
	dirty    chan struct{}
	workerID uint
	dispatch *dispatch.Dispatcher
	hash     [sha256.Size]byte
	revision int64
}

func (p *PolicyEngine) Changed() {
	select {
	case p.dirty <- struct{}{}:
	default:
	}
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

func (p *PolicyEngine) Recompute(ctx context.Context) error {
	db := p.db.WithContext(ctx)

	var (
		groups  []uint
		devices []storage.Device
		users   []storage.User
	)

	err := db.Transaction(func(tx *gorm.DB) error {
		return errors.Join(
			tx.Model(&storage.GroupWorker{}).Where("worker_id = ?", p.workerID).Pluck("group_id", &groups).Error,
			tx.Select(policyDeviceColumns).Find(&devices).Error,
			tx.Select(policyUserColumns).Find(&users).Error,
		)
	})
	if err != nil {
		return err
	}

	owners := make(map[uint]*storage.User, len(users))
	for i := range users {
		owners[users[i].ID] = &users[i]
	}

	now := time.Now()

	policy := wire.Policy{Devices: make([]wire.DevicePolicy, 0, len(devices))}

	allowed := make(map[uint]bool, len(groups))
	for _, id := range groups {
		allowed[id] = true
	}

	if len(allowed) == 0 {
		policy.Verification = &wire.Verification{Denied: map[string]bool{}}
	}

	for i := range devices {
		d := &devices[i]

		var owner *storage.User
		if d.UserID != nil {
			owner = owners[*d.UserID]
		}

		if len(allowed) > 0 && (owner == nil || owner.GroupID == nil || !allowed[*owner.GroupID]) {
			continue
		}

		if !d.Allowed(owner, now) {
			if policy.Verification != nil {
				sum := sha256.Sum256([]byte(d.NodeKey))
				policy.Verification.Denied[hex.EncodeToString(sum[:])] = true
			}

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

		if owner != nil {
			entry.UserID = owner.ID
		}

		if until := d.ValidUntil(owner); until != nil {
			entry.ValidUntil = new(until.UTC())
		}

		policy.Devices = append(policy.Devices, entry)
	}

	slices.SortFunc(policy.Devices, func(a, b wire.DevicePolicy) int { return cmp.Compare(a.NodeKey, b.NodeKey) })

	data, err := json.Marshal(policy)
	if err != nil {
		return err
	}

	hash := sha256.Sum256(data)
	if hash == p.hash {
		return nil
	}

	policy.Revision = max(time.Now().UnixMilli(), p.revision+1)
	p.dispatch.UpdatePolicy(policy)
	p.hash, p.revision = hash, policy.Revision
	_ = caelum.Info("local policy applied", caelum.Int64("revision", policy.Revision))

	return nil
}

func (p *PolicyEngine) PolicyLoop(ctx context.Context) error {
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

			continue
		case <-debounce:
			debounce = nil
		case <-tick.C:
		}

		if err := p.Recompute(ctx); err != nil && ctx.Err() == nil {
			_ = caelum.Error("recompute policy", caelum.Err(err))
		}
	}
}
