package store

import "time"

type SyncSource struct {
	ID            uint       `gorm:"primaryKey"                       json:"id"`
	Name          string     `gorm:"size:128;uniqueIndex;not null"    json:"name"`
	Type          string     `gorm:"size:16;not null"                 json:"type"`
	Enabled       bool       `json:"enabled"`
	BaseURL       string     `json:"base_url"`
	Tailnet       string     `json:"tailnet,omitempty"`
	APIKey        string     `json:"-"`
	ClientID      string     `json:"-"`
	ClientSecret  string     `json:"-"`
	InsecureTLS   bool       `json:"insecure_tls"`
	IntervalSec   int        `json:"interval_sec"`
	DefaultLimits Limits     `gorm:"embedded;embeddedPrefix:default_" json:"default_limits"`
	LastSyncAt    *time.Time `json:"last_sync_at,omitempty"`
	LastError     string     `json:"last_error,omitempty"`
	LastStats     string     `json:"last_stats,omitempty"`
	CreatedAt     time.Time  `json:"created_at"`
	UpdatedAt     time.Time  `json:"updated_at"`
}
