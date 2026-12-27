package control

import (
	"context"
	"errors"
	"time"

	"github.com/Sn0wo2/caelum"
	"github.com/Sn0wo2/derpctl/internal/common"
	"github.com/Sn0wo2/derpctl/internal/dispatch"
	"github.com/Sn0wo2/derpctl/internal/storage"
	"gorm.io/gorm"
)

func (p *Engine) Changed() {
	select {
	case p.dirty <- struct{}{}:
	default:
	}
}

var (
	policyDeviceColumns = []string{
		"o_auth_node", "o_auth_until", "node_key", "user_id", "active", "banned", "expires_at", "kick_seq",
		"quota_bytes", "quota_mode", "quota_used_up", "quota_used_down",
		"rate_up_bps", "rate_down_bps",
	}
	policyUserColumns = []string{
		"id", "group_id", "banned", "expires_at", "kick_seq",
		"quota_bytes", "quota_mode", "quota_used_up", "quota_used_down",
		"rate_up_bps", "rate_down_bps",
	}
)

func (p *Engine) Recompute(ctx context.Context) error {
	db := p.DB.WithContext(ctx)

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

	policy := dispatch.Policy{Devices: make(map[string]dispatch.Device, len(devices))}

	allowed := make(map[uint]bool, len(groups))
	for _, id := range groups {
		allowed[id] = true
	}

	if len(allowed) == 0 && p.cfg.AllowVerifiedUnregistered {
		policy.Denied = map[string]bool{}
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

		key, err := common.NormalizeNodeKey(d.NodeKey)
		if err != nil {
			_ = caelum.Warn("policy device skipped", caelum.String("node_key", d.NodeKey), caelum.Err(err))

			continue
		}

		if !d.Allowed(owner, now) {
			if policy.Denied != nil {
				policy.Denied[key] = true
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

		entry := dispatch.Device{
			KickSeq: kick, RateUpBps: max(up, 0), RateDownBps: max(down, 0),
		}

		if owner != nil {
			entry.UserID = owner.ID
		}

		if until := d.ValidUntil(owner); until != nil {
			entry.ValidUntil = until.UTC()
		}

		policy.Devices[key] = entry
	}

	if revision := p.dispatch.UpdatePolicy(policy); revision != 0 {
		_ = caelum.Info("local policy applied", caelum.Int64("revision", revision))
	}

	return nil
}

func (p *Engine) PolicyLoop(ctx context.Context) error {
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
