package store

import (
	"cmp"
	"errors"
	"strings"
	"time"

	"github.com/Sn0wo2/agnosco"
	"github.com/glebarez/sqlite"
	"github.com/veynu/nodus"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/logger"
	"tailscale.com/types/key"
)

const SourceManual, QuotaTotal, QuotaUp, QuotaDown, ResetNone, ResetDaily, ResetWeekly, ResetMonthly, WorkerOnlineWindow = "manual", "total", "up", "down", "none", "daily", "weekly", "monthly", 30 * time.Second

var drivers = agnosco.NewRegistry[gorm.Dialector]()

type Setting struct {
	Name  string `gorm:"primaryKey;size:64"`
	Value string
}
type Limits struct {
	QuotaBytes    int64  `json:"quota_bytes"`
	QuotaMode     string `gorm:"size:8"          json:"quota_mode"`
	QuotaReset    string `gorm:"size:8"          json:"quota_reset"`
	QuotaResetDay int    `json:"quota_reset_day"`
	RateUpBps     int64  `json:"rate_up_bps"`
	RateDownBps   int64  `json:"rate_down_bps"`
}
type Usage struct {
	QuotaPeriodStart time.Time `json:"quota_period_start"`
	QuotaUsedUp      int64     `json:"quota_used_up"`
	QuotaUsedDown    int64     `json:"quota_used_down"`
	TotalUp          int64     `json:"total_up"`
	TotalDown        int64     `json:"total_down"`
}
type User struct {
	ID        uint       `gorm:"primaryKey"              json:"id"`
	Name      string     `gorm:"size:128;index;not null" json:"name"`
	Note      string     `json:"note"`
	GroupID   *uint      `gorm:"index"                   json:"group_id,omitempty"`
	Source    string     `gorm:"size:16;not null"        json:"source"`
	Banned    bool       `json:"banned"`
	BanReason string     `json:"ban_reason,omitempty"`
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
	Limits
	Usage
	KickSeq   int64     `json:"kick_seq"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}
type Device struct {
	ID        uint       `gorm:"primaryKey"                   json:"id"`
	UserID    *uint      `gorm:"index"                        json:"user_id,omitempty"`
	Name      string     `gorm:"size:256"                     json:"name"`
	NodeKey   string     `gorm:"size:80;uniqueIndex;not null" json:"node_key"`
	Note      string     `json:"note"`
	Source    string     `gorm:"size:16;not null"             json:"source"`
	Active    bool       `json:"active"`
	Banned    bool       `json:"banned"`
	BanReason string     `json:"ban_reason,omitempty"`
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
	Limits
	Usage
	KickSeq    int64      `json:"kick_seq"`
	LastSeenAt *time.Time `json:"last_seen_at,omitempty"`
	CreatedAt  time.Time  `json:"created_at"`
	UpdatedAt  time.Time  `json:"updated_at"`
}
type Group struct {
	ID        uint      `gorm:"primaryKey"                    json:"id"`
	Name      string    `gorm:"size:128;uniqueIndex;not null" json:"name"`
	Note      string    `json:"note"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}
type GroupWorker struct {
	GroupID  uint `gorm:"primaryKey;index:idx_group_worker_worker" json:"group_id"`
	WorkerID uint `gorm:"primaryKey;index"                         json:"worker_id"`
}
type Worker struct {
	ID               uint       `gorm:"primaryKey"                    json:"id"`
	Name             string     `gorm:"size:128;uniqueIndex;not null" json:"name"`
	Enabled          bool       `json:"enabled"`
	APIURL           string     `json:"api_url,omitempty"`
	APIToken         string     `json:"-"`
	RegionID         int        `json:"region_id"`
	RegionCode       string     `json:"region_code"`
	RegionName       string     `json:"region_name"`
	HostName         string     `json:"hostname"`
	IPv4             string     `json:"ipv4,omitempty"`
	IPv6             string     `json:"ipv6,omitempty"`
	STUNPort         int        `json:"stun_port"`
	DERPPort         int        `json:"derp_port"`
	STUNOnly         bool       `json:"stun_only"`
	CanPort80        bool       `json:"can_port_80"`
	CertName         string     `json:"cert_name,omitempty"`
	InsecureForTests bool       `json:"insecure_for_tests"`
	RelayEnabled     bool       `json:"relay_enabled"`
	RelayPort        int        `json:"relay_port"`
	RelayControlURL  string     `json:"relay_control_url,omitempty"`
	RelayHostname    string     `json:"relay_hostname,omitempty"`
	RelayTags        []string   `gorm:"serializer:json"               json:"relay_tags,omitempty"`
	RelayStatic      []string   `gorm:"serializer:json"               json:"relay_static_endpoints,omitempty"`
	PublicKey        string     `json:"public_key,omitempty"`
	Version          string     `json:"version,omitempty"`
	LastSeenAt       *time.Time `json:"last_seen_at,omitempty"`
	LastAddr         string     `json:"last_addr,omitempty"`
	AppliedRevision  int64      `json:"applied_revision"`
	TotalUp          int64      `json:"total_up"`
	TotalDown        int64      `json:"total_down"`
	CreatedAt        time.Time  `json:"created_at"`
	UpdatedAt        time.Time  `json:"updated_at"`
}
type TrafficHourly struct {
	Bucket             time.Time `gorm:"primaryKey;autoIncrement:false;index:idx_hourly_user,priority:2;index:idx_hourly_device,priority:2;index:idx_hourly_worker,priority:2"`
	WorkerID           uint      `gorm:"primaryKey;autoIncrement:false;index:idx_hourly_worker,priority:1"`
	DeviceID           uint      `gorm:"primaryKey;autoIncrement:false;index:idx_hourly_device,priority:1"`
	UserID             uint      `gorm:"primaryKey;autoIncrement:false;index:idx_hourly_user,priority:1"`
	Up, Down           int64
	RelayUp, RelayDown int64 `gorm:"not null;default:0"`
}
type TrafficDaily struct {
	Bucket             time.Time `gorm:"primaryKey;autoIncrement:false;index:idx_daily_user,priority:2;index:idx_daily_device,priority:2;index:idx_daily_worker,priority:2"`
	WorkerID           uint      `gorm:"primaryKey;autoIncrement:false;index:idx_daily_worker,priority:1"`
	DeviceID           uint      `gorm:"primaryKey;autoIncrement:false;index:idx_daily_device,priority:1"`
	UserID             uint      `gorm:"primaryKey;autoIncrement:false;index:idx_daily_user,priority:1"`
	Up, Down           int64
	RelayUp, RelayDown int64 `gorm:"not null;default:0"`
}
type Session struct {
	Transport string    `gorm:"size:16"          json:"transport,omitempty"`
	ID        uint      `gorm:"primaryKey"       json:"id"`
	WorkerID  uint      `gorm:"index"            json:"worker_id"`
	DeviceID  uint      `gorm:"index"            json:"device_id"`
	UserID    uint      `gorm:"index"            json:"user_id"`
	NodeKey   string    `gorm:"size:80"          json:"node_key"`
	ConnID    string    `gorm:"size:64"          json:"conn_id"`
	Remote    string    `json:"remote"`
	StartedAt time.Time `json:"started_at"`
	EndedAt   time.Time `gorm:"index"            json:"ended_at"`
	Up        int64     `json:"up"`
	Down      int64     `json:"down"`
	Reason    string    `json:"reason,omitempty"`
}
type IngestCursor struct {
	WorkerID  uint   `gorm:"primaryKey;autoIncrement:false"`
	StreamID  string `gorm:"primaryKey;size:64"`
	LastSeq   int64
	UpdatedAt time.Time
}

func init() {
	drivers.Register(agnosco.Driver[gorm.Dialector]{Name: "sqlite", Schemes: []string{"sqlite", "sqlite3"}, Open: func(dsn string) gorm.Dialector {
		_, path, _ := strings.Cut(dsn, "://")
		if !strings.Contains(path, "?") {
			path += "?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_txlock=immediate"
		}

		return sqlite.Open(path)
	}})
}

func Open(app *nodus.Context, dsn string) (*gorm.DB, error) {
	dialector, err := drivers.Open(dsn)
	if err != nil {
		return nil, err
	}

	db, err := gorm.Open(dialector, &gorm.Config{Logger: logger.Discard, SkipDefaultTransaction: true, NowFunc: func() time.Time { return time.Now().UTC() }})
	if err != nil {
		return nil, err
	}

	pool, err := db.DB()
	if err != nil {
		return nil, err
	}

	if _, err := app.Register(pool); err != nil {
		return nil, errors.Join(err, pool.Close())
	}

	return db, nil
}

func Migrate(db *gorm.DB) error {
	if db.Migrator().HasColumn(&Worker{}, "token_hash") {
		if err := db.Migrator().DropColumn(&Worker{}, "token_hash"); err != nil {
			return err
		}
	}

	return db.AutoMigrate(&Setting{}, &User{}, &Device{}, &Worker{}, &Group{}, &GroupWorker{}, &TrafficHourly{}, &TrafficDaily{}, &Session{}, &IngestCursor{})
}

func GetSetting(db *gorm.DB, name string) (string, error) {
	var s Setting

	err := db.Limit(1).Find(&s, "name = ?", name).Error

	return s.Value, err
}

func SetSetting(db *gorm.DB, name, value string) error {
	return db.Clauses(clause.OnConflict{UpdateAll: true}).Create(&Setting{Name: name, Value: value}).Error
}

func NormalizeNodeKey(s string) (string, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return "", errors.New("empty node key")
	}

	var k key.NodePublic
	if err := k.UnmarshalText([]byte("nodekey:" + strings.TrimPrefix(s, "nodekey:"))); err != nil {
		return "", err
	}

	return k.String(), nil
}

func (l Limits) WithDefaults() Limits {
	l.QuotaMode = cmp.Or(l.QuotaMode, QuotaTotal)
	l.QuotaReset = cmp.Or(l.QuotaReset, ResetNone)

	return l
}

func (l Limits) Exceeded(u Usage) bool {
	if l.QuotaBytes <= 0 {
		return false
	}

	switch l.QuotaMode {
	case QuotaUp:
		return u.QuotaUsedUp >= l.QuotaBytes
	case QuotaDown:
		return u.QuotaUsedDown >= l.QuotaBytes
	default:
		return u.QuotaUsedUp+u.QuotaUsedDown >= l.QuotaBytes
	}
}

func PeriodStart(reset string, day int, now time.Time) time.Time {
	now = now.UTC()
	midnight := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)

	switch reset {
	case ResetDaily:
		return midnight
	case ResetWeekly:
		return midnight.AddDate(0, 0, -((int(now.Weekday()) - day%7 + 7) % 7))
	case ResetMonthly:
		if start := MonthlyBoundary(now.Year(), now.Month(), day); !start.After(now) {
			return start
		}

		return MonthlyBoundary(now.Year(), now.Month()-1, day)
	default:
		return time.Time{}
	}
}

func MonthlyBoundary(year int, month time.Month, day int) time.Time {
	return time.Date(year, month, min(max(day, 1), time.Date(year, month+1, 0, 0, 0, 0, 0, time.UTC).Day()), 0, 0, 0, 0, time.UTC)
}

func (d *Device) Allowed(u *User, now time.Time) bool {
	until := d.ValidUntil(u)

	return d.Active && !d.Banned && !d.Exceeded(d.Usage) && (until == nil || now.Before(*until)) && (u == nil || (!u.Banned && !u.Exceeded(u.Usage)))
}

func (d *Device) ValidUntil(u *User) *time.Time {
	if u == nil || u.ExpiresAt == nil || (d.ExpiresAt != nil && d.ExpiresAt.Before(*u.ExpiresAt)) {
		return d.ExpiresAt
	}

	return u.ExpiresAt
}

func (w *Worker) Online(now time.Time) bool {
	return w.LastSeenAt != nil && now.Sub(*w.LastSeenAt) <= WorkerOnlineWindow
}
