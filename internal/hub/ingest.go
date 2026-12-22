package hub

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/Sn0wo2/caelum"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/Sn0wo2/derpctl/internal/logx"
	"github.com/Sn0wo2/derpctl/internal/store"
	"github.com/Sn0wo2/derpctl/internal/wire"
)

const (
	insertBatch = 16
	lookupBatch = 500
	usageBatch  = 50
)

var (
	errWorkerGone = errors.New("worker no longer exists")

	deviceColumns = []string{"id", "node_key", "user_id", "quota_bytes", "quota_mode", "quota_reset", "quota_reset_day", "rate_up_bps", "rate_down_bps", "quota_used_up", "quota_used_down"}
	userColumns   = []string{"id", "quota_bytes", "quota_mode", "quota_reset", "quota_reset_day", "rate_up_bps", "rate_down_bps", "quota_used_up", "quota_used_down"}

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

type ingestResult struct {
	acked      int64
	traffic    int
	sessions   int
	duplicates int
	crossed    bool
}

type delta struct{ up, down int64 }

func (d *delta) add(up, down int64) {
	d.up += up
	d.down += down
}

type rollup struct {
	delta
	relay delta
}
type rollupKey struct {
	bucket       int64
	device, user uint
}

type deviceUsage struct {
	delta
	device *store.Device
	seen   time.Time
}

type userUsage struct {
	delta
	user *store.User
}

type aggregate struct {
	total    delta
	devices  map[uint]*deviceUsage
	users    map[uint]*userUsage
	hourly   map[rollupKey]*rollup
	daily    map[rollupKey]*rollup
	sessions []store.Session
	traffic  int
	unknown  int
}

func (h *Hub) Ingest(ctx context.Context, workerID uint, addr string, rep *wire.RecordsResponse) (int64, error) {
	mu := &h.workerLocks[workerID%uint(len(h.workerLocks))]

	mu.Lock()
	defer mu.Unlock()

	var res ingestResult

	err := h.db.WithContext(ctx).Transaction(func(tx *gorm.DB) (err error) {
		res, err = h.apply(tx, workerID, addr, rep, time.Now().UTC())

		return err
	})
	if err != nil {
		return 0, err
	}

	h.records.WithLabelValues(wire.KindTraffic).Add(float64(res.traffic))
	h.records.WithLabelValues(wire.KindSession).Add(float64(res.sessions))
	h.duplicates.Add(float64(res.duplicates))
	h.setLive(workerID, rep.Conns)

	if res.crossed {
		h.Changed()
	}

	return res.acked, nil
}

func (h *Hub) apply(tx *gorm.DB, workerID uint, addr string, rep *wire.RecordsResponse, now time.Time) (ingestResult, error) {
	cursor := store.IngestCursor{WorkerID: workerID, StreamID: rep.StreamID}
	if err := tx.FirstOrCreate(&cursor).Error; err != nil {
		return ingestResult{}, err
	}

	fresh, acked := unseen(rep.Records, cursor.LastSeq)

	var reset int

	if len(fresh) > 0 {
		var err error
		if reset, err = resetQuotas(tx, now); err != nil {
			return ingestResult{}, err
		}
	}

	res := ingestResult{acked: acked, duplicates: len(rep.Records) - len(fresh)}

	for i := range fresh {
		fresh[i].NodeKey, _ = store.NormalizeNodeKey(fresh[i].NodeKey)
	}

	byKey, owners, err := lookup(tx, fresh)
	if err != nil {
		return ingestResult{}, err
	}

	agg := h.aggregate(workerID, fresh, byKey, owners, now)
	res.traffic, res.sessions = agg.traffic, len(agg.sessions)

	if agg.unknown > 0 {
		logx.Warn("ignored report records of unknown kind", caelum.Uint("worker", workerID), caelum.Int("count", agg.unknown))
	}

	if err := updateWorker(tx, workerID, addr, rep.Info, agg.total, now); err != nil {
		return ingestResult{}, err
	}

	if res.crossed, err = updateUsage(tx, agg); err != nil {
		return ingestResult{}, err
	}

	res.crossed = res.crossed || reset > 0

	if err := writeHistory(tx, workerID, agg); err != nil {
		return ingestResult{}, err
	}

	if acked > cursor.LastSeq {
		if err := tx.Model(&cursor).Update("last_seq", acked).Error; err != nil {
			return ingestResult{}, err
		}
	}

	return res, nil
}

func unseen(recs []wire.Record, acked int64) ([]wire.Record, int64) {
	slices.SortStableFunc(recs, func(a, b wire.Record) int { return cmp.Compare(a.Seq, b.Seq) })

	var fresh []wire.Record

	for _, rec := range recs {
		if rec.Seq > acked {
			acked = rec.Seq
			fresh = append(fresh, rec)
		}
	}

	return fresh, acked
}

func lookup(tx *gorm.DB, recs []wire.Record) (map[string]*store.Device, map[uint]*store.User, error) {
	keys := make([]string, 0, len(recs))

	for _, rec := range recs {
		if rec.NodeKey != "" {
			keys = append(keys, rec.NodeKey)
		}
	}

	slices.Sort(keys)

	byKey := make(map[string]*store.Device, len(keys))

	var userIDs []uint

	for batch := range slices.Chunk(slices.Compact(keys), lookupBatch) {
		var devices []store.Device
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

	owners := make(map[uint]*store.User)

	for batch := range slices.Chunk(slices.Compact(userIDs), lookupBatch) {
		var users []store.User
		if err := tx.Select(userColumns).Where("id IN ?", batch).Find(&users).Error; err != nil {
			return nil, nil, err
		}

		for i := range users {
			owners[users[i].ID] = &users[i]
		}
	}

	return byKey, owners, nil
}

func (h *Hub) aggregate(workerID uint, recs []wire.Record, byKey map[string]*store.Device, owners map[uint]*store.User, now time.Time) *aggregate {
	agg := &aggregate{
		devices: map[uint]*deviceUsage{},
		users:   map[uint]*userUsage{},
		hourly:  map[rollupKey]*rollup{},
		daily:   map[rollupKey]*rollup{},
	}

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
			at = clamp(rec.At.UTC(), time.Time{}, now.Add(time.Minute))
		}

		up, down := max(rec.Up, 0), max(rec.Down, 0)

		switch rec.Kind {
		case wire.KindTraffic:
			agg.traffic++
			agg.total.add(up, down)

			if dev != nil {
				usage := getOrNew(agg.devices, devID)
				usage.device = dev
				usage.add(up, down)

				if at.After(usage.seen) {
					usage.seen = at
				}
			}

			if owner := owners[userID]; owner != nil {
				usage := getOrNew(agg.users, userID)
				usage.user = owner
				usage.add(up, down)
			}

			if b, ok := bucketOf(at, now, h.cfg.HourlyRetention, time.Hour); ok {
				bucket := getOrNew(agg.hourly, rollupKey{b, devID, userID})
				bucket.add(up, down)

				if rec.Transport == wire.TransportRelay {
					bucket.relay.add(up, down)
				}
			}

			if b, ok := bucketOf(at, now, h.cfg.DailyRetention, 24*time.Hour); ok {
				bucket := getOrNew(agg.daily, rollupKey{b, devID, userID})
				bucket.add(up, down)

				if rec.Transport == wire.TransportRelay {
					bucket.relay.add(up, down)
				}
			}
		case wire.KindSession:
			session := store.Session{
				Transport: rec.Transport,
				WorkerID:  workerID,
				DeviceID:  devID,
				UserID:    userID,
				NodeKey:   rec.NodeKey,
				ConnID:    rec.ConnID,
				Remote:    rec.Remote,
				StartedAt: at,
				EndedAt:   at,
				Up:        up,
				Down:      down,
				Reason:    rec.Reason,
			}

			if rec.StartedAt != nil {
				session.StartedAt = rec.StartedAt.UTC()
			}

			agg.sessions = append(agg.sessions, session)
		default:
			agg.unknown++
		}
	}

	return agg
}

func getOrNew[K comparable, V any](m map[K]*V, key K) *V {
	v, ok := m[key]
	if !ok {
		v = new(V)
		m[key] = v
	}

	return v
}

func bucketOf(at, now time.Time, retention, step time.Duration) (int64, bool) {
	b := at.Truncate(step)

	return b.Unix(), !b.Before(now.Add(-retention).Truncate(step))
}

func clamp(t, lo, hi time.Time) time.Time {
	switch {
	case t.Before(lo):
		return lo
	case t.After(hi):
		return hi
	default:
		return t
	}
}

func updateWorker(tx *gorm.DB, id uint, addr string, info wire.WorkerInfo, total delta, now time.Time) error {
	res := tx.Model(&store.Worker{}).Where("id = ?", id).UpdateColumns(map[string]any{
		"last_seen_at":     now,
		"last_addr":        addr,
		"version":          info.Version,
		"public_key":       info.PublicKey,
		"applied_revision": info.AppliedRevision,
		"total_up":         gorm.Expr("total_up + ?", total.up),
		"total_down":       gorm.Expr("total_down + ?", total.down),
	})
	if res.Error != nil {
		return res.Error
	}

	if res.RowsAffected == 0 {
		return errWorkerGone
	}

	return nil
}

func updateUsage(tx *gorm.DB, agg *aggregate) (bool, error) {
	var crossed bool

	devices := make([][]any, 0, len(agg.devices))
	for id, usage := range agg.devices {
		devices = append(devices, []any{id, usage.up, usage.down, usage.seen})
		crossed = crossed || pushedOver(usage.device.Limits, usage.device.Usage, usage.delta)
	}

	if err := applyDeltas(tx, "device_delta", "id INTEGER PRIMARY KEY, up INTEGER NOT NULL, down INTEGER NOT NULL, seen TEXT", 4, devices,
		`UPDATE devices SET
			quota_used_up = quota_used_up + d.up,
			quota_used_down = quota_used_down + d.down,
			total_up = total_up + d.up,
			total_down = total_down + d.down,
			last_seen_at = CASE WHEN last_seen_at IS NULL OR last_seen_at < d.seen THEN d.seen ELSE last_seen_at END
		FROM device_delta d WHERE devices.id = d.id`); err != nil {
		return false, err
	}

	users := make([][]any, 0, len(agg.users))
	for id, usage := range agg.users {
		users = append(users, []any{id, usage.up, usage.down})
		crossed = crossed || pushedOver(usage.user.Limits, usage.user.Usage, usage.delta)
	}

	err := applyDeltas(tx, "user_delta", "id INTEGER PRIMARY KEY, up INTEGER NOT NULL, down INTEGER NOT NULL", 3, users,
		`UPDATE users SET
			quota_used_up = quota_used_up + d.up,
			quota_used_down = quota_used_down + d.down,
			total_up = total_up + d.up,
			total_down = total_down + d.down
		FROM user_delta d WHERE users.id = d.id`)

	return crossed, err
}

func applyDeltas(tx *gorm.DB, table, ddl string, width int, rows [][]any, update string) error {
	if len(rows) == 0 {
		return nil
	}

	if err := tx.Exec("CREATE TEMP TABLE IF NOT EXISTS " + table + " (" + ddl + ")").Error; err != nil {
		return err
	}

	if err := tx.Exec("DELETE FROM " + table).Error; err != nil {
		return err
	}

	for chunk := range slices.Chunk(rows, usageBatch) {
		var b strings.Builder

		b.WriteString("INSERT INTO " + table + " VALUES ")

		args := make([]any, 0, len(chunk)*width)

		for i, row := range chunk {
			if i > 0 {
				b.WriteByte(',')
			}

			b.WriteString("(" + strings.Repeat("?,", width-1) + "?)")

			args = append(args, row...)
		}

		if err := tx.Exec(b.String(), args...).Error; err != nil {
			return err
		}
	}

	return tx.Exec(update).Error
}

func pushedOver(limits store.Limits, before store.Usage, d delta) bool {
	after := before
	after.QuotaUsedUp += d.up
	after.QuotaUsedDown += d.down

	return !limits.Exceeded(before) && limits.Exceeded(after)
}

func writeHistory(tx *gorm.DB, workerID uint, agg *aggregate) error {
	if err := writeRollups[store.TrafficHourly](tx, workerID, agg.hourly); err != nil {
		return err
	}

	if err := writeRollups[store.TrafficDaily](tx, workerID, agg.daily); err != nil {
		return err
	}

	return tx.CreateInBatches(agg.sessions, insertBatch).Error
}

func writeRollups[T store.TrafficHourly | store.TrafficDaily](tx *gorm.DB, workerID uint, buckets map[rollupKey]*rollup) error {
	rows := make([]T, 0, len(buckets))

	for key, d := range buckets {
		rows = append(rows, T(store.TrafficHourly{
			Bucket:    time.Unix(key.bucket, 0).UTC(),
			WorkerID:  workerID,
			DeviceID:  key.device,
			UserID:    key.user,
			Up:        d.up,
			Down:      d.down,
			RelayUp:   d.relay.up,
			RelayDown: d.relay.down,
		}))
	}

	return tx.Clauses(rollupConflict).CreateInBatches(rows, insertBatch).Error
}
