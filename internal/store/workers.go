package store

import (
	"time"
)

const WorkerOnlineWindow = 30 * time.Second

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

func (w *Worker) Online(now time.Time) bool {
	return w.LastSeenAt != nil && now.Sub(*w.LastSeenAt) <= WorkerOnlineWindow
}
