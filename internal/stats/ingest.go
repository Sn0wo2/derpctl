package stats

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	"github.com/Sn0wo2/caelum"
	"github.com/Sn0wo2/derpctl/internal/storage"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/samber/lo"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const insertBatch = 100

type Accounting struct {
	DB                                 *gorm.DB
	HourlyRetention, DailyRetention    time.Duration
	SessionRetention, ScheduleInterval time.Duration
	NotifyChange                       func()
}

func getOrNew[K comparable, V any](m map[K]*V, key K) *V {
	v, ok := m[key]
	if !ok {
		v = new(V)
		m[key] = v
	}

	return v
}

var (
	errWorkerGone  = errors.New("worker no longer exists")
	deviceColumns  = []string{"id", "node_key", "user_id", "quota_bytes", "quota_mode", "quota_reset", "quota_reset_day", "quota_period_start", "quota_used_up", "quota_used_down"}
	userColumns    = []string{"id", "quota_bytes", "quota_mode", "quota_reset", "quota_reset_day", "quota_period_start", "quota_used_up", "quota_used_down"}
	rollupConflict = clause.OnConflict{
		Columns: []clause.Column{{Name: "bucket"}, {Name: "worker_id"}, {Name: "device_id"}, {Name: "user_id"}},
		DoUpdates: clause.Assignments(map[string]any{
			"relay_up":   gorm.Expr("? + ?", clause.Column{Table: clause.CurrentTable, Name: "relay_up"}, clause.Column{Table: "excluded", Name: "relay_up"}),
			"relay_down": gorm.Expr("? + ?", clause.Column{Table: clause.CurrentTable, Name: "relay_down"}, clause.Column{Table: "excluded", Name: "relay_down"}),
			"up":         gorm.Expr("? + ?", clause.Column{Table: clause.CurrentTable, Name: "up"}, clause.Column{Table: "excluded", Name: "up"}),
			"down":       gorm.Expr("? + ?", clause.Column{Table: clause.CurrentTable, Name: "down"}, clause.Column{Table: "excluded", Name: "down"}),
		}),
	}
)

type IngestResult struct {
	acked   int64
	crossed bool
}

type (
	Delta  struct{ up, down int64 }
	Rollup struct {
		Delta
		relay Delta
	}
)

type RollupKey struct {
	bucket       int64
	device, user uint
}
type DeviceUsage struct {
	Delta
	quota  Delta
	device *storage.Device
	seen   time.Time
}
type UserUsage struct {
	Delta
	quota Delta
	user  *storage.User
}
type Aggregate struct {
	total    Delta
	devices  map[uint]*DeviceUsage
	users    map[uint]*UserUsage
	hourly   map[RollupKey]*Rollup
	daily    map[RollupKey]*Rollup
	sessions []storage.Session
	unknown  int
}

func (d *Delta) Add(up, down int64) {
	d.up += up
	d.down += down
}

func (a *Accounting) Ingest(ctx context.Context, workerID uint, streamID string, info wire.WorkerInfo, records []wire.Record) (int64, error) {
	var res IngestResult

	err := a.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) (err error) {
		res, err = a.Apply(tx, workerID, streamID, info, records, time.Now().UTC())

		return err
	})
	if err != nil {
		return 0, err
	}

	if res.crossed {
		a.NotifyChange()
	}

	return res.acked, nil
}

func (a *Accounting) Apply(tx *gorm.DB, workerID uint, streamID string, info wire.WorkerInfo, records []wire.Record, now time.Time) (IngestResult, error) {
	cursor := storage.IngestCursor{WorkerID: workerID, StreamID: streamID}
	if err := tx.FirstOrCreate(&cursor).Error; err != nil {
		return IngestResult{}, err
	}

	first, _ := slices.BinarySearchFunc(records, cursor.LastSeq+1, func(r wire.Record, seq int64) int {
		return cmp.Compare(r.Seq, seq)
	})
	fresh := records[first:]

	res := IngestResult{acked: cursor.LastSeq}
	if len(fresh) > 0 {
		res.acked = fresh[len(fresh)-1].Seq
	}

	keys := lo.FilterMap(fresh, func(rec wire.Record, _ int) (string, bool) { return rec.NodeKey, rec.NodeKey != "" })

	devicesByKey, err := storage.FindIn[storage.Device](tx, "node_key", keys, deviceColumns...)
	if err != nil {
		return IngestResult{}, err
	}

	userIDs := lo.FilterMap(devicesByKey, func(d storage.Device, _ int) (uint, bool) { return lo.FromPtr(d.UserID), d.UserID != nil })

	usersByID, err := storage.FindIn[storage.User](tx, "id", userIDs, userColumns...)
	if err != nil {
		return IngestResult{}, err
	}

	reset := func(model any, l storage.Limits, u *storage.Usage) error {
		start := storage.PeriodStart(l.QuotaReset, l.QuotaResetDay, now)
		if !u.QuotaPeriodStart.Before(start) {
			return nil
		}

		u.QuotaPeriodStart, u.QuotaUsedUp, u.QuotaUsedDown = start, 0, 0
		res.crossed = true

		return tx.Model(model).UpdateColumns(map[string]any{
			"quota_period_start": start, "quota_used_up": 0, "quota_used_down": 0,
		}).Error
	}

	byKey := make(map[string]*storage.Device, len(devicesByKey))
	for i := range devicesByKey {
		d := &devicesByKey[i]
		if err := reset(d, d.Limits, &d.Usage); err != nil {
			return IngestResult{}, err
		}

		byKey[d.NodeKey] = d
	}

	owners := make(map[uint]*storage.User, len(usersByID))
	for i := range usersByID {
		u := &usersByID[i]
		if err := reset(u, u.Limits, &u.Usage); err != nil {
			return IngestResult{}, err
		}

		owners[u.ID] = u
	}

	agg := a.Aggregate(workerID, fresh, byKey, owners, now)

	if agg.unknown > 0 {
		_ = caelum.Warn("ignored report records of unknown kind", caelum.Uint("worker", workerID), caelum.Int("count", agg.unknown))
	}

	w := tx.Model(&storage.Worker{}).Where("id = ?", workerID).UpdateColumns(map[string]any{
		"last_seen_at": now, "last_addr": "local",
		"version": info.Version, "public_key": info.PublicKey, "applied_revision": info.AppliedRevision,
		"total_up": gorm.Expr("total_up + ?", agg.total.up), "total_down": gorm.Expr("total_down + ?", agg.total.down),
	})
	if w.Error != nil {
		return IngestResult{}, w.Error
	}

	if w.RowsAffected == 0 {
		return IngestResult{}, errWorkerGone
	}

	applyDeltas := func(rows [][]any, update string) error {
		for chunk := range slices.Chunk(rows, insertBatch) {
			values := clause.Expr{SQL: "VALUES ?", Vars: []any{chunk}, WithoutParentheses: true}
			if err := tx.Exec(update, values).Error; err != nil {
				return err
			}
		}

		return nil
	}

	devices := make([][]any, 0, len(agg.devices))
	for id, usage := range agg.devices {
		devices = append(devices, []any{id, usage.quota.up, usage.quota.down, usage.up, usage.down, usage.seen})
		res.crossed = res.crossed || PushedOver(usage.device.Limits, usage.device.Usage, usage.quota)
	}

	if err := applyDeltas(devices, `WITH d(id,quota_up,quota_down,up,down,seen) AS (?)
		UPDATE devices SET
			quota_used_up = quota_used_up + d.quota_up,
			quota_used_down = quota_used_down + d.quota_down,
			total_up = total_up + d.up,
			total_down = total_down + d.down,
			last_seen_at = CASE WHEN last_seen_at IS NULL OR last_seen_at < d.seen THEN d.seen ELSE last_seen_at END
		FROM d WHERE devices.id = d.id`); err != nil {
		return IngestResult{}, err
	}

	users := make([][]any, 0, len(agg.users))
	for id, usage := range agg.users {
		users = append(users, []any{id, usage.quota.up, usage.quota.down, usage.up, usage.down})
		res.crossed = res.crossed || PushedOver(usage.user.Limits, usage.user.Usage, usage.quota)
	}

	if err := applyDeltas(users, `WITH d(id,quota_up,quota_down,up,down) AS (?)
		UPDATE users SET
			quota_used_up = quota_used_up + d.quota_up,
			quota_used_down = quota_used_down + d.quota_down,
			total_up = total_up + d.up,
			total_down = total_down + d.down
		FROM d WHERE users.id = d.id`); err != nil {
		return IngestResult{}, err
	}

	hourly := lo.MapToSlice(agg.hourly, func(key RollupKey, d *Rollup) storage.TrafficHourly {
		return storage.TrafficHourly{
			Bucket: time.Unix(key.bucket, 0).UTC(), WorkerID: workerID, DeviceID: key.device, UserID: key.user,
			Up: d.up, Down: d.down, RelayUp: d.relay.up, RelayDown: d.relay.down,
		}
	})
	daily := lo.MapToSlice(agg.daily, func(key RollupKey, d *Rollup) storage.TrafficDaily {
		return storage.TrafficDaily{
			Bucket: time.Unix(key.bucket, 0).UTC(), WorkerID: workerID, DeviceID: key.device, UserID: key.user,
			Up: d.up, Down: d.down, RelayUp: d.relay.up, RelayDown: d.relay.down,
		}
	})

	for _, rows := range []any{hourly, daily} {
		if err := tx.Clauses(rollupConflict).CreateInBatches(rows, insertBatch).Error; err != nil {
			return IngestResult{}, err
		}
	}

	if err := tx.CreateInBatches(agg.sessions, insertBatch).Error; err != nil {
		return IngestResult{}, err
	}

	if res.acked > cursor.LastSeq {
		if err := tx.Model(&cursor).Update("last_seq", res.acked).Error; err != nil {
			return IngestResult{}, err
		}
	}

	return res, nil
}

func (a *Accounting) Aggregate(workerID uint, recs []wire.Record, byKey map[string]*storage.Device, owners map[uint]*storage.User, now time.Time) *Aggregate {
	agg := &Aggregate{
		devices: map[uint]*DeviceUsage{},
		users:   map[uint]*UserUsage{},
		hourly:  map[RollupKey]*Rollup{},
		daily:   map[RollupKey]*Rollup{},
	}
	limit := now.Add(time.Minute)
	hourCutoff := now.Add(-a.HourlyRetention).Truncate(time.Hour)
	dayCutoff := now.Add(-a.DailyRetention).Truncate(24 * time.Hour)

	for _, rec := range recs {
		dev := byKey[rec.NodeKey]

		var devID, userID uint
		if dev != nil {
			devID = dev.ID
			if dev.UserID != nil {
				userID = *dev.UserID
			}
		}

		at := now
		if !rec.At.IsZero() {
			at = rec.At.UTC()
			if at.Before(time.Time{}) {
				at = time.Time{}
			} else if at.After(limit) {
				at = limit
			}
		}

		up, down := max(rec.Up, 0), max(rec.Down, 0)
		switch rec.Kind {
		case wire.KindTraffic:
			agg.total.Add(up, down)

			if dev != nil {
				usage := getOrNew(agg.devices, devID)

				usage.device = dev
				usage.Add(up, down)

				if !at.Before(dev.QuotaPeriodStart) {
					usage.quota.Add(up, down)
				}

				if at.After(usage.seen) {
					usage.seen = at
				}
			}

			if owner := owners[userID]; owner != nil {
				usage := getOrNew(agg.users, userID)

				usage.user = owner
				usage.Add(up, down)

				if !at.Before(owner.QuotaPeriodStart) {
					usage.quota.Add(up, down)
				}
			}

			for _, series := range [...]struct {
				bucket, cutoff time.Time
				rows           map[RollupKey]*Rollup
			}{
				{at.Truncate(time.Hour), hourCutoff, agg.hourly},
				{at.Truncate(24 * time.Hour), dayCutoff, agg.daily},
			} {
				if series.bucket.Before(series.cutoff) {
					continue
				}

				bucket := getOrNew(series.rows, RollupKey{series.bucket.Unix(), devID, userID})
				bucket.Add(up, down)

				if rec.Transport == wire.TransportRelay {
					bucket.relay.Add(up, down)
				}
			}
		case wire.KindSession:
			session := storage.Session{
				Transport: rec.Transport, WorkerID: workerID, DeviceID: devID, UserID: userID, NodeKey: rec.NodeKey, ConnID: rec.ConnID,
				Remote: rec.Remote, StartedAt: at, EndedAt: at, Up: up, Down: down, Reason: rec.Reason,
			}
			if rec.StartedAt != nil {
				started := rec.StartedAt.UTC()
				if started.Before(time.Time{}) {
					started = time.Time{}
				} else if started.After(session.EndedAt) {
					started = session.EndedAt
				}

				session.StartedAt = started
			}

			agg.sessions = append(agg.sessions, session)
		default:
			agg.unknown++
		}
	}

	return agg
}

func PushedOver(limits storage.Limits, before storage.Usage, d Delta) bool {
	after := before
	after.QuotaUsedUp += d.up
	after.QuotaUsedDown += d.down

	return !limits.Exceeded(before) && limits.Exceeded(after)
}
