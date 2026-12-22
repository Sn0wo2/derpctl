package store

import "time"

type TrafficHourly struct {
	Bucket    time.Time `gorm:"primaryKey;autoIncrement:false;index:idx_hourly_user,priority:2;index:idx_hourly_device,priority:2;index:idx_hourly_worker,priority:2"`
	WorkerID  uint      `gorm:"primaryKey;autoIncrement:false;index:idx_hourly_worker,priority:1"`
	DeviceID  uint      `gorm:"primaryKey;autoIncrement:false;index:idx_hourly_device,priority:1"`
	UserID    uint      `gorm:"primaryKey;autoIncrement:false;index:idx_hourly_user,priority:1"`
	Up        int64
	Down      int64
	RelayUp   int64 `gorm:"not null;default:0"`
	RelayDown int64 `gorm:"not null;default:0"`
}

type TrafficDaily struct {
	Bucket    time.Time `gorm:"primaryKey;autoIncrement:false;index:idx_daily_user,priority:2;index:idx_daily_device,priority:2;index:idx_daily_worker,priority:2"`
	WorkerID  uint      `gorm:"primaryKey;autoIncrement:false;index:idx_daily_worker,priority:1"`
	DeviceID  uint      `gorm:"primaryKey;autoIncrement:false;index:idx_daily_device,priority:1"`
	UserID    uint      `gorm:"primaryKey;autoIncrement:false;index:idx_daily_user,priority:1"`
	Up        int64
	Down      int64
	RelayUp   int64 `gorm:"not null;default:0"`
	RelayDown int64 `gorm:"not null;default:0"`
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
