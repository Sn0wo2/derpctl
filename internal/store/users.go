package store

import (
	"cmp"
	"time"
)

const (
	SourceManual    = "manual"
	SourceTailscale = "tailscale"
	SourceHeadscale = "headscale"

	QuotaTotal = "total"
	QuotaUp    = "up"
	QuotaDown  = "down"

	ResetNone    = "none"
	ResetDaily   = "daily"
	ResetWeekly  = "weekly"
	ResetMonthly = "monthly"
)

type Limits struct {
	QuotaBytes    int64  `json:"quota_bytes"`
	QuotaMode     string `gorm:"size:8"          json:"quota_mode"`
	QuotaReset    string `gorm:"size:8"          json:"quota_reset"`
	QuotaResetDay int    `json:"quota_reset_day"`
	RateUpBps     int64  `json:"rate_up_bps"`
	RateDownBps   int64  `json:"rate_down_bps"`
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

type Usage struct {
	QuotaPeriodStart time.Time `json:"quota_period_start"`
	QuotaUsedUp      int64     `json:"quota_used_up"`
	QuotaUsedDown    int64     `json:"quota_used_down"`
	TotalUp          int64     `json:"total_up"`
	TotalDown        int64     `json:"total_down"`
}

type User struct {
	ID         uint       `gorm:"primaryKey"                             json:"id"`
	Name       string     `gorm:"size:128;index;not null"                json:"name"`
	Note       string     `json:"note"`
	GroupID    *uint      `gorm:"index"                                  json:"group_id,omitempty"`
	Source     string     `gorm:"size:16;not null"                       json:"source"`
	SourceID   *uint      `gorm:"uniqueIndex:idx_user_external"          json:"source_id,omitempty"`
	ExternalID string     `gorm:"size:256;uniqueIndex:idx_user_external" json:"external_id,omitempty"`
	Banned     bool       `json:"banned"`
	BanReason  string     `json:"ban_reason,omitempty"`
	ExpiresAt  *time.Time `json:"expires_at,omitempty"`
	Limits
	Usage
	KickSeq   int64     `json:"kick_seq"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

type Device struct {
	ID         uint       `gorm:"primaryKey"                               json:"id"`
	UserID     *uint      `gorm:"index"                                    json:"user_id,omitempty"`
	Name       string     `gorm:"size:256"                                 json:"name"`
	NodeKey    string     `gorm:"size:80;uniqueIndex;not null"             json:"node_key"`
	Note       string     `json:"note"`
	Source     string     `gorm:"size:16;not null"                         json:"source"`
	SourceID   *uint      `gorm:"uniqueIndex:idx_device_external"          json:"source_id,omitempty"`
	ExternalID string     `gorm:"size:256;uniqueIndex:idx_device_external" json:"external_id,omitempty"`
	Active     bool       `json:"active"`
	Banned     bool       `json:"banned"`
	BanReason  string     `json:"ban_reason,omitempty"`
	ExpiresAt  *time.Time `json:"expires_at,omitempty"`
	Limits
	Usage
	KickSeq    int64      `json:"kick_seq"`
	LastSeenAt *time.Time `json:"last_seen_at,omitempty"`
	CreatedAt  time.Time  `json:"created_at"`
	UpdatedAt  time.Time  `json:"updated_at"`
}
