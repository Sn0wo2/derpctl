package stats

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Sn0wo2/caelum"
	"github.com/Sn0wo2/derpctl/internal/common"
	"github.com/Sn0wo2/derpctl/internal/storage"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/samber/lo"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const insertBatch, lookupBatch = 16, 500

type Accounting struct {
	DB                              *gorm.DB
	HourlyRetention, DailyRetention time.Duration
	NotifyChange                    func()
	workerLocks                     [64]sync.Mutex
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
	deviceColumns  = []string{"id", "node_key", "user_id", "quota_bytes", "quota_mode", "quota_reset", "quota_reset_day", "quota_period_start", "rate_up_bps", "rate_down_bps", "quota_used_up", "quota_used_down"}
	userColumns    = []string{"id", "quota_bytes", "quota_mode", "quota_reset", "quota_reset_day", "quota_period_start", "rate_up_bps", "rate_down_bps", "quota_used_up", "quota_used_down"}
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

func (a *Accounting) Ingest(ctx context.Context, workerID uint, addr string, rep *wire.RecordsResponse) (int64, error) {
	mu := &a.workerLocks[workerID%uint(len(a.workerLocks))]
	mu.Lock()
	defer mu.Unlock()

	var res IngestResult

	err := a.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) (err error) {
		res, err = a.Apply(tx, workerID, addr, rep, time.Now().UTC())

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

func (a *Accounting) Apply(tx *gorm.DB, workerID uint, addr string, rep *wire.RecordsResponse, now time.Time) (IngestResult, error) {
	cursor := storage.IngestCursor{WorkerID: workerID, StreamID: rep.StreamID}
	if err := tx.FirstOrCreate(&cursor).Error; err != nil {
		return IngestResult{}, err
	}

	slices.SortStableFunc(rep.Records, func(a, b wire.Record) int { return cmp.Compare(a.Seq, b.Seq) })

	var fresh []wire.Record

	acked := cursor.LastSeq
	for _, rec := range rep.Records {
		if rec.Seq > acked {
			acked = rec.Seq
			fresh = append(fresh, rec)
		}
	}

	res := IngestResult{acked: acked}

	for i := range fresh {
		fresh[i].NodeKey, _ = common.NormalizeNodeKey(fresh[i].NodeKey)
	}

	var reset int

	if len(fresh) > 0 {
		var resetErr error
		if reset, resetErr = ResetQuotas(tx, now); resetErr != nil {
			return IngestResult{}, resetErr
		}
	}

	byKey, owners, err := Lookup(tx, fresh)
	if err != nil {
		return IngestResult{}, err
	}

	agg := a.Aggregate(workerID, fresh, byKey, owners, now)

	if agg.unknown > 0 {
		_ = caelum.Warn("ignored report records of unknown kind", caelum.Uint("worker", workerID), caelum.Int("count", agg.unknown))
	}

	w := tx.Model(&storage.Worker{}).Where("id = ?", workerID).UpdateColumns(map[string]any{
		"last_seen_at": now, "last_addr": addr,
		"version": rep.Info.Version, "public_key": rep.Info.PublicKey, "applied_revision": rep.Info.AppliedRevision,
		"total_up": gorm.Expr("total_up + ?", agg.total.up), "total_down": gorm.Expr("total_down + ?", agg.total.down),
	})
	if w.Error != nil {
		return IngestResult{}, w.Error
	}

	if w.RowsAffected == 0 {
		return IngestResult{}, errWorkerGone
	}

	devices := make([][]any, 0, len(agg.devices))
	for id, usage := range agg.devices {
		devices = append(devices, []any{id, usage.quota.up, usage.quota.down, usage.up, usage.down, usage.seen})
		res.crossed = res.crossed || PushedOver(usage.device.Limits, usage.device.Usage, usage.quota)
	}

	applyDeltas := func(table, ddl string, width int, rows [][]any, update string) error {
		if len(rows) == 0 {
			return nil
		}

		if err := tx.Exec("CREATE TEMP TABLE IF NOT EXISTS " + table + " (" + ddl + ")").Error; err != nil {
			return err
		}

		if err := tx.Exec("DELETE FROM " + table).Error; err != nil {
			return err
		}

		pattern := "(" + strings.Repeat("?,", width-1) + "?),"
		for chunk := range slices.Chunk(rows, 50) {
			sql := "INSERT INTO " + table + " VALUES " + strings.TrimSuffix(strings.Repeat(pattern, len(chunk)), ",")
			if err := tx.Exec(sql, slices.Concat(chunk...)...).Error; err != nil {
				return err
			}
		}

		return tx.Exec(update).Error
	}

	if err := applyDeltas("device_delta", "id INTEGER PRIMARY KEY, quota_up INTEGER NOT NULL, quota_down INTEGER NOT NULL, up INTEGER NOT NULL, down INTEGER NOT NULL, seen TEXT", 6, devices,
		`UPDATE devices SET
			quota_used_up = quota_used_up + d.quota_up,
			quota_used_down = quota_used_down + d.quota_down,
			total_up = total_up + d.up,
			total_down = total_down + d.down,
			last_seen_at = CASE WHEN last_seen_at IS NULL OR last_seen_at < d.seen THEN d.seen ELSE last_seen_at END
		FROM device_delta d WHERE devices.id = d.id`); err != nil {
		return IngestResult{}, err
	}

	users := make([][]any, 0, len(agg.users))
	for id, usage := range agg.users {
		users = append(users, []any{id, usage.quota.up, usage.quota.down, usage.up, usage.down})
		res.crossed = res.crossed || PushedOver(usage.user.Limits, usage.user.Usage, usage.quota)
	}

	if err := applyDeltas("user_delta", "id INTEGER PRIMARY KEY, quota_up INTEGER NOT NULL, quota_down INTEGER NOT NULL, up INTEGER NOT NULL, down INTEGER NOT NULL", 5, users,
		`UPDATE users SET
			quota_used_up = quota_used_up + d.quota_up,
			quota_used_down = quota_used_down + d.quota_down,
			total_up = total_up + d.up,
			total_down = total_down + d.down
		FROM user_delta d WHERE users.id = d.id`); err != nil {
		return IngestResult{}, err
	}

	res.crossed = res.crossed || reset > 0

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

	if acked > cursor.LastSeq {
		if err := tx.Model(&cursor).Update("last_seq", acked).Error; err != nil {
			return IngestResult{}, err
		}
	}

	return res, nil
}

func Lookup(tx *gorm.DB, recs []wire.Record) (map[string]*storage.Device, map[uint]*storage.User, error) {
	keys := lo.FilterMap(recs, func(rec wire.Record, _ int) (string, bool) { return rec.NodeKey, rec.NodeKey != "" })

	slices.Sort(keys)
	byKey := make(map[string]*storage.Device, len(keys))

	var userIDs []uint

	for batch := range slices.Chunk(slices.Compact(keys), lookupBatch) {
		var devices []storage.Device
		if err := tx.Select(deviceColumns).Where("node_key IN ?", batch).Find(&devices).Error; err != nil {
			return nil, nil, err
		}

		for i := range devices {
			byKey[devices[i].NodeKey] = &devices[i]
			if devices[i].UserID != nil {
				userIDs = append(userIDs, *devices[i].UserID)
			}
		}
	}

	slices.Sort(userIDs)

	owners := make(map[uint]*storage.User)

	for batch := range slices.Chunk(slices.Compact(userIDs), lookupBatch) {
		var users []storage.User
		if err := tx.Select(userColumns).Where("id IN ?", batch).Find(&users).Error; err != nil {
			return nil, nil, err
		}

		for i := range users {
			owners[users[i].ID] = &users[i]
		}
	}

	return byKey, owners, nil
}

func (a *Accounting) Aggregate(workerID uint, recs []wire.Record, byKey map[string]*storage.Device, owners map[uint]*storage.User, now time.Time) *Aggregate {
	agg := &Aggregate{
		devices: map[uint]*DeviceUsage{},
		users:   map[uint]*UserUsage{},
		hourly:  map[RollupKey]*Rollup{},
		daily:   map[RollupKey]*Rollup{},
	}
	limit := now.Add(time.Minute)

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

			if b, ok := BucketOf(at, now, a.HourlyRetention, time.Hour); ok {
				bucket := getOrNew(agg.hourly, RollupKey{b, devID, userID})
				bucket.Add(up, down)

				if rec.Transport == wire.TransportRelay {
					bucket.relay.Add(up, down)
				}
			}

			if b, ok := BucketOf(at, now, a.DailyRetention, 24*time.Hour); ok {
				bucket := getOrNew(agg.daily, RollupKey{b, devID, userID})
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
