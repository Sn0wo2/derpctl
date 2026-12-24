package stats

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/Sn0wo2/caelum"
	"github.com/Sn0wo2/derpctl/internal/common/db"
	nodekey "github.com/Sn0wo2/derpctl/internal/common/key"
	"github.com/Sn0wo2/derpctl/internal/storage"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/prometheus/client_golang/prometheus"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const insertBatch, lookupBatch = 16, 500

type AccountingConfig struct {
	HourlyRetention time.Duration
	DailyRetention  time.Duration
}

type Accounting struct {
	db          *gorm.DB
	cfg         AccountingConfig
	live        *LiveRegistry
	changed     func()
	workerLocks [64]sync.Mutex
	records     *prometheus.CounterVec
	duplicates  prometheus.Counter
}

func NewAccounting(database *gorm.DB, cfg AccountingConfig, live *LiveRegistry, changed func(), reg prometheus.Registerer) *Accounting {
	records := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "derpctl_ingest_records_total", Help: "Ledger records applied by the hub, by kind.",
	}, []string{"kind"})
	duplicates := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "derpctl_ingest_duplicate_records_total", Help: "Ledger records ignored because their sequence number was already applied.",
	})

	records.WithLabelValues(wire.KindTraffic)
	records.WithLabelValues(wire.KindSession)
	reg.MustRegister(records, duplicates)

	return &Accounting{db: database, cfg: cfg, live: live, changed: changed, records: records, duplicates: duplicates}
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
	deviceColumns  = []string{"id", "node_key", "user_id", "quota_bytes", "quota_mode", "quota_reset", "quota_reset_day", "rate_up_bps", "rate_down_bps", "quota_used_up", "quota_used_down"}
	userColumns    = []string{"id", "quota_bytes", "quota_mode", "quota_reset", "quota_reset_day", "rate_up_bps", "rate_down_bps", "quota_used_up", "quota_used_down"}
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
	acked      int64
	traffic    int
	sessions   int
	duplicates int
	crossed    bool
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
	device *storage.Device
	seen   time.Time
}
type UserUsage struct {
	Delta
	user *storage.User
}
type Aggregate struct {
	total    Delta
	devices  map[uint]*DeviceUsage
	users    map[uint]*UserUsage
	hourly   map[RollupKey]*Rollup
	daily    map[RollupKey]*Rollup
	sessions []storage.Session
	traffic  int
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

	err := a.db.WithContext(ctx).Transaction(func(tx *gorm.DB) (err error) {
		res, err = a.Apply(tx, workerID, addr, rep, time.Now().UTC())

		return err
	})
	if err != nil {
		return 0, err
	}

	a.records.WithLabelValues(wire.KindTraffic).Add(float64(res.traffic))
	a.records.WithLabelValues(wire.KindSession).Add(float64(res.sessions))
	a.duplicates.Add(float64(res.duplicates))
	a.live.Record(workerID, rep.Conns)

	if res.crossed {
		a.changed()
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

	res := IngestResult{acked: acked, duplicates: len(rep.Records) - len(fresh)}

	var reset int

	if len(fresh) > 0 {
		var err error
		if reset, err = ResetQuotas(tx, now); err != nil {
			return IngestResult{}, err
		}
	}

	for i := range fresh {
		fresh[i].NodeKey, _ = nodekey.Normalize(fresh[i].NodeKey)
	}

	byKey, owners, err := Lookup(tx, fresh)
	if err != nil {
		return IngestResult{}, err
	}

	agg := a.Aggregate(workerID, fresh, byKey, owners, now)

	res.traffic, res.sessions = agg.traffic, len(agg.sessions)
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
		devices = append(devices, []any{id, usage.up, usage.down, usage.seen})
		res.crossed = res.crossed || PushedOver(usage.device.Limits, usage.device.Usage, usage.Delta)
	}

	if err := db.ApplyDeltas(tx, "device_delta", "id INTEGER PRIMARY KEY, up INTEGER NOT NULL, down INTEGER NOT NULL, seen TEXT", 4, devices,
		`UPDATE devices SET
			quota_used_up = quota_used_up + d.up,
			quota_used_down = quota_used_down + d.down,
			total_up = total_up + d.up,
			total_down = total_down + d.down,
			last_seen_at = CASE WHEN last_seen_at IS NULL OR last_seen_at < d.seen THEN d.seen ELSE last_seen_at END
		FROM device_delta d WHERE devices.id = d.id`); err != nil {
		return IngestResult{}, err
	}

	users := make([][]any, 0, len(agg.users))
	for id, usage := range agg.users {
		users = append(users, []any{id, usage.up, usage.down})
		res.crossed = res.crossed || PushedOver(usage.user.Limits, usage.user.Usage, usage.Delta)
	}

	if err := db.ApplyDeltas(tx, "user_delta", "id INTEGER PRIMARY KEY, up INTEGER NOT NULL, down INTEGER NOT NULL", 3, users,
		`UPDATE users SET
			quota_used_up = quota_used_up + d.up,
			quota_used_down = quota_used_down + d.down,
			total_up = total_up + d.up,
			total_down = total_down + d.down
		FROM user_delta d WHERE users.id = d.id`); err != nil {
		return IngestResult{}, err
	}

	res.crossed = res.crossed || reset > 0

	hourly := make([]storage.TrafficHourly, 0, len(agg.hourly))

	for key, d := range agg.hourly {
		hourly = append(hourly, storage.TrafficHourly{
			Bucket: time.Unix(key.bucket, 0).UTC(), WorkerID: workerID, DeviceID: key.device, UserID: key.user,
			Up: d.up, Down: d.down, RelayUp: d.relay.up, RelayDown: d.relay.down,
		})
	}

	daily := make([]storage.TrafficDaily, 0, len(agg.daily))

	for key, d := range agg.daily {
		daily = append(daily, storage.TrafficDaily{
			Bucket: time.Unix(key.bucket, 0).UTC(), WorkerID: workerID, DeviceID: key.device, UserID: key.user,
			Up: d.up, Down: d.down, RelayUp: d.relay.up, RelayDown: d.relay.down,
		})
	}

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
	keys := make([]string, 0, len(recs))
	for _, rec := range recs {
		if rec.NodeKey != "" {
			keys = append(keys, rec.NodeKey)
		}
	}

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
			agg.traffic++
			agg.total.Add(up, down)

			if dev != nil {
				usage := getOrNew(agg.devices, devID)
				usage.device = dev
				usage.Add(up, down)

				if at.After(usage.seen) {
					usage.seen = at
				}
			}

			if owner := owners[userID]; owner != nil {
				usage := getOrNew(agg.users, userID)
				usage.user = owner
				usage.Add(up, down)
			}

			if b, ok := BucketOf(at, now, a.cfg.HourlyRetention, time.Hour); ok {
				bucket := getOrNew(agg.hourly, RollupKey{b, devID, userID})
				bucket.Add(up, down)

				if rec.Transport == wire.TransportRelay {
					bucket.relay.Add(up, down)
				}
			}

			if b, ok := BucketOf(at, now, a.cfg.DailyRetention, 24*time.Hour); ok {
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
