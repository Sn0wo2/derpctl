package syncer

import (
	"cmp"
	"fmt"
	"time"

	"github.com/Sn0wo2/caelum"
	"gorm.io/gorm"

	"github.com/Sn0wo2/derpctl/internal/logx"
	"github.com/Sn0wo2/derpctl/internal/store"
)

const maxWarnings = 50

type reconciler struct {
	tx      *gorm.DB
	src     *store.SyncSource
	res     Result
	dropped int
	present map[string]bool
	users   map[string]*store.User
	byExt   map[string]*store.Device
	byKey   map[string]*store.Device
}

func reconcile(tx *gorm.DB, src *store.SyncSource, nodes []node) (Result, error) {
	var (
		users   []store.User
		devices []store.Device
	)

	if err := tx.Where("source_id = ?", src.ID).Find(&users).Error; err != nil {
		return Result{}, err
	}

	if err := tx.Find(&devices).Error; err != nil {
		return Result{}, err
	}

	r := &reconciler{
		tx:      tx,
		src:     src,
		present: make(map[string]bool, len(nodes)),
		users:   make(map[string]*store.User, len(users)),
		byExt:   make(map[string]*store.Device),
		byKey:   make(map[string]*store.Device, len(devices)),
	}

	for i := range users {
		r.users[users[i].ExternalID] = &users[i]
	}

	active := 0

	for i := range devices {
		d := &devices[i]
		r.byKey[d.NodeKey] = d

		if d.SourceID != nil && *d.SourceID == src.ID {
			r.byExt[d.ExternalID] = d

			if d.Active {
				active++
			}
		}
	}

	total := len(nodes)

	nodes = r.usable(nodes)
	if total > 0 && len(nodes) == 0 && active > 0 {
		return Result{}, fmt.Errorf("remote returned %d devices but none usable, refusing to deactivate %d active devices", total, active)
	}

	for _, n := range nodes {
		if err := r.apply(n); err != nil {
			return Result{}, err
		}
	}

	if err := r.deactivateMissing(); err != nil {
		return Result{}, err
	}

	if r.dropped > 0 {
		r.res.Warnings = append(r.res.Warnings, fmt.Sprintf("%d more warnings omitted", r.dropped))
	}

	return r.res, nil
}

func (r *reconciler) usable(nodes []node) []node {
	out := make([]node, 0, len(nodes))

	for _, n := range nodes {
		if n.id == "" {
			r.warnf("skipping device %q: no id", n.name)

			continue
		}

		if r.present[n.id] {
			r.warnf("skipping device %q: duplicate id %s", n.name, n.id)

			continue
		}

		r.present[n.id] = true

		key, err := store.NormalizeNodeKey(n.key)
		if err != nil {
			r.warnf("skipping device %q (%s): %v", n.name, n.id, err)

			continue
		}

		n.key = key
		out = append(out, n)
	}

	return out
}

func (r *reconciler) apply(n node) error {
	d, dirty := r.byExt[n.id], false

	if d == nil {
		switch owner := r.byKey[n.key]; {
		case owner == nil:
		case owner.SourceID != nil && *owner.SourceID == r.src.ID && !r.present[owner.ExternalID]:
			delete(r.byExt, owner.ExternalID)
			owner.ExternalID = n.id
			r.byExt[n.id] = owner
			d, dirty = owner, true
		default:
			r.conflict(n, owner)

			return nil
		}
	}

	userID, err := r.user(n)
	if err != nil {
		return err
	}

	if d == nil {
		return r.create(n, userID)
	}

	return r.update(d, n, userID, dirty)
}

func (r *reconciler) user(n node) (*uint, error) {
	if n.userID == "" {
		return nil, nil //nolint:nilnil // nodes without a user have no user ID
	}

	u := r.users[n.userID]

	switch {
	case u == nil:
		limits := r.src.DefaultLimits.WithDefaults()
		sourceID := r.src.ID

		u = &store.User{
			Name:             n.userName,
			Source:           r.src.Type,
			SourceID:         &sourceID,
			ExternalID:       n.userID,
			Limits:           limits,
			QuotaPeriodStart: store.PeriodStart(limits.QuotaReset, limits.QuotaResetDay, time.Now()),
		}

		if err := r.tx.Create(u).Error; err != nil {
			return nil, err
		}

		r.users[n.userID] = u
		r.res.UsersCreated++
	case u.Name != n.userName:
		u.Name = n.userName

		if err := r.tx.Model(u).Select("Name").Updates(u).Error; err != nil {
			return nil, err
		}

		r.res.UsersUpdated++
	}

	id := u.ID

	return &id, nil
}

func (r *reconciler) create(n node, userID *uint) error {
	sourceID := r.src.ID

	d := &store.Device{
		UserID:     userID,
		Name:       cmp.Or(n.name, n.id),
		NodeKey:    n.key,
		Source:     r.src.Type,
		SourceID:   &sourceID,
		ExternalID: n.id,
		Active:     n.active,
		Limits:     store.Limits{}.WithDefaults(),
	}

	if err := r.tx.Create(d).Error; err != nil {
		return err
	}

	r.byExt[n.id] = d
	r.byKey[n.key] = d
	r.res.DevicesCreated++

	return nil
}

func (r *reconciler) update(d *store.Device, n node, userID *uint, dirty bool) error {
	if name := cmp.Or(n.name, n.id); d.Name != name {
		d.Name, dirty = name, true
	}

	if d.NodeKey != n.key {
		if owner := r.byKey[n.key]; owner != nil {
			r.conflict(n, owner)

			n.active, userID = false, d.UserID
		} else {
			delete(r.byKey, d.NodeKey)
			d.NodeKey, dirty = n.key, true
			r.byKey[n.key] = d
		}
	}

	if !sameID(d.UserID, userID) {
		d.UserID, dirty = userID, true
	}

	if d.Active != n.active {
		d.Active, dirty = n.active, true
	}

	if !dirty {
		return nil
	}

	if err := r.tx.Model(d).Select("ExternalID", "Name", "NodeKey", "UserID", "Active").Updates(d).Error; err != nil {
		return err
	}

	r.res.DevicesUpdated++

	return nil
}

func (r *reconciler) deactivateMissing() error {
	for id, d := range r.byExt {
		if r.present[id] || !d.Active {
			continue
		}

		if err := r.tx.Model(d).Update("active", false).Error; err != nil {
			return err
		}

		d.Active = false
		r.res.DevicesDeactivated++
	}

	return nil
}

func (r *reconciler) conflict(n node, owner *store.Device) {
	r.res.Conflicts++
	r.warnf("device %q (%s): node key already belongs to %s device #%d %q", n.name, n.id, owner.Source, owner.ID, owner.Name)
}

func (r *reconciler) warnf(format string, args ...any) {
	if len(r.res.Warnings) >= maxWarnings {
		r.dropped++

		return
	}

	msg := fmt.Sprintf(format, args...)
	r.res.Warnings = append(r.res.Warnings, msg)

	logx.Warn(msg, caelum.String("source", r.src.Name))
}

func sameID(a, b *uint) bool {
	return a == b || (a != nil && b != nil && *a == *b)
}
