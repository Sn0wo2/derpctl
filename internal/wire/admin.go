package wire

import (
	"time"

	"github.com/oapi-codegen/nullable"
)

type Optional[T any] struct{ nullable.Nullable[T] }

func (o *Optional[T]) UnmarshalJSON(b []byte) error {
	if string(b) == `""` {
		o.SetNull()

		return nil
	}

	return o.Nullable.UnmarshalJSON(b)
}
func (o Optional[T]) MarshalJSON() ([]byte, error) { return o.Nullable.MarshalJSON() }
func (o Optional[T]) IsZero() bool                 { return !o.IsSpecified() }

type (
	Command struct{}
	Limits  struct {
		QuotaBytes    int64  `json:"quota_bytes"`
		QuotaMode     string `json:"quota_mode"`
		QuotaReset    string `json:"quota_reset"`
		QuotaResetDay int    `json:"quota_reset_day"`
		RateUpBps     int64  `json:"rate_up_bps"`
		RateDownBps   int64  `json:"rate_down_bps"`
	}
)

type Usage struct {
	QuotaPeriodStart time.Time `json:"quota_period_start"`
	QuotaUsedUp      int64     `json:"quota_used_up"`
	QuotaUsedDown    int64     `json:"quota_used_down"`
	TotalUp          int64     `json:"total_up"`
	TotalDown        int64     `json:"total_down"`
}
type UserView struct {
	ID        uint       `json:"id"`
	Name      string     `json:"name"`
	Note      string     `json:"note"`
	GroupID   *uint      `json:"group_id,omitempty"`
	Source    string     `json:"source"`
	Banned    bool       `json:"banned"`
	BanReason string     `json:"ban_reason,omitempty"`
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
	Limits
	Usage
	KickSeq       int64     `json:"kick_seq"`
	CreatedAt     time.Time `json:"created_at"`
	UpdatedAt     time.Time `json:"updated_at"`
	GroupName     string    `json:"group_name,omitempty"`
	Devices       int64     `json:"devices"`
	Connections   int       `json:"connections"`
	QuotaExceeded bool      `json:"quota_exceeded"`
}
type DeviceView struct {
	ID        uint       `json:"id"`
	UserID    *uint      `json:"user_id,omitempty"`
	Name      string     `json:"name"`
	NodeKey   string     `json:"node_key"`
	Note      string     `json:"note"`
	Source    string     `json:"source"`
	Active    bool       `json:"active"`
	Banned    bool       `json:"banned"`
	BanReason string     `json:"ban_reason,omitempty"`
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
	Limits
	Usage
	KickSeq       int64      `json:"kick_seq"`
	LastSeenAt    *time.Time `json:"last_seen_at,omitempty"`
	CreatedAt     time.Time  `json:"created_at"`
	UpdatedAt     time.Time  `json:"updated_at"`
	UserName      string     `json:"user_name"`
	Connections   int        `json:"connections"`
	QuotaExceeded bool       `json:"quota_exceeded"`
	Allowed       bool       `json:"allowed"`
}
type WorkerView struct {
	ID               uint       `json:"id"`
	Name             string     `json:"name"`
	Enabled          bool       `json:"enabled"`
	APIURL           string     `json:"api_url,omitempty"`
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
	RelayTags        []string   `json:"relay_tags,omitempty"`
	RelayStatic      []string   `json:"relay_static_endpoints,omitempty"`
	PublicKey        string     `json:"public_key,omitempty"`
	Version          string     `json:"version,omitempty"`
	LastSeenAt       *time.Time `json:"last_seen_at,omitempty"`
	LastAddr         string     `json:"last_addr,omitempty"`
	AppliedRevision  int64      `json:"applied_revision"`
	TotalUp          int64      `json:"total_up"`
	TotalDown        int64      `json:"total_down"`
	CreatedAt        time.Time  `json:"created_at"`
	UpdatedAt        time.Time  `json:"updated_at"`
	Online           bool       `json:"online"`
	Connections      int        `json:"connections"`
	HasAPIToken      bool       `json:"has_api_token"`
}
type GroupView struct {
	ID        uint      `json:"id"`
	Name      string    `json:"name"`
	Note      string    `json:"note"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
	Users     int64     `json:"users"`
	WorkerIDs []uint    `json:"worker_ids"`
}
type SettingsView struct {
	DERPMapToken       string `json:"derpmap_token"`
	OmitDefaultRegions bool   `json:"omit_default_regions"`
}
type OverviewWorkers struct {
	Total  int `json:"total"`
	Online int `json:"online"`
}
type OverviewTraffic struct {
	Up        int64 `json:"up"`
	Down      int64 `json:"down"`
	TodayUp   int64 `json:"today_up"`
	TodayDown int64 `json:"today_down"`
}
type OverviewView struct {
	Workers     OverviewWorkers `json:"workers"`
	Users       int64           `json:"users"`
	Devices     int64           `json:"devices"`
	Connections int             `json:"connections"`
	Traffic     OverviewTraffic `json:"traffic"`
	Version     string          `json:"version"`
}
type StatsPoint struct {
	T    time.Time `json:"t"`
	Up   int64     `json:"up"`
	Down int64     `json:"down"`
}
type StatsSeries struct {
	ID     uint         `json:"id"`
	Name   string       `json:"name"`
	Points []StatsPoint `json:"points"`
}
type StatsTotal struct {
	ID   uint   `json:"id"`
	Name string `json:"name"`
	Up   int64  `json:"up"`
	Down int64  `json:"down"`
}
type StatsView struct {
	Granularity string        `json:"granularity"`
	From        time.Time     `json:"from"`
	To          time.Time     `json:"to"`
	Series      []StatsSeries `json:"series"`
	Totals      []StatsTotal  `json:"totals"`
}
type ConnView struct {
	LiveConn
	WorkerName string `json:"worker_name"`
	DeviceID   uint   `json:"device_id"`
	DeviceName string `json:"device_name"`
	UserID     uint   `json:"user_id"`
	UserName   string `json:"user_name"`
}
type SessionView struct {
	Transport  string    `json:"transport,omitempty"`
	ID         uint      `json:"id"`
	WorkerID   uint      `json:"worker_id"`
	DeviceID   uint      `json:"device_id"`
	UserID     uint      `json:"user_id"`
	NodeKey    string    `json:"node_key"`
	ConnID     string    `json:"conn_id"`
	Remote     string    `json:"remote"`
	StartedAt  time.Time `json:"started_at"`
	EndedAt    time.Time `json:"ended_at"`
	Up         int64     `json:"up"`
	Down       int64     `json:"down"`
	Reason     string    `json:"reason,omitempty"`
	WorkerName string    `json:"worker_name"`
	DeviceName string    `json:"device_name"`
	UserName   string    `json:"user_name"`
}
type LimitsInput struct {
	QuotaBytes    *int64  `json:"quota_bytes"`
	QuotaMode     *string `json:"quota_mode"`
	QuotaReset    *string `json:"quota_reset"`
	QuotaResetDay *int    `json:"quota_reset_day"`
	RateUpBps     *int64  `json:"rate_up_bps"`
	RateDownBps   *int64  `json:"rate_down_bps"`
}
type UserInput struct {
	Name      *string             `json:"name"`
	Note      *string             `json:"note"`
	GroupID   Optional[uint]      `json:"group_id,omitzero"`
	ExpiresAt Optional[time.Time] `json:"expires_at,omitzero"`
	LimitsInput
}
type DeviceInput struct {
	NodeKey   *string             `json:"node_key"`
	UserID    Optional[uint]      `json:"user_id,omitzero"`
	Name      *string             `json:"name"`
	Note      *string             `json:"note"`
	ExpiresAt Optional[time.Time] `json:"expires_at,omitzero"`
	LimitsInput
}
type WorkerInput struct {
	Name             *string   `json:"name"`
	Enabled          *bool     `json:"enabled"`
	APIURL           *string   `json:"api_url"`
	APIToken         *string   `json:"api_token"`
	RegionID         *int      `json:"region_id"`
	RegionCode       *string   `json:"region_code"`
	RegionName       *string   `json:"region_name"`
	HostName         *string   `json:"hostname"`
	IPv4             *string   `json:"ipv4"`
	IPv6             *string   `json:"ipv6"`
	STUNPort         *int      `json:"stun_port"`
	DERPPort         *int      `json:"derp_port"`
	STUNOnly         *bool     `json:"stun_only"`
	CanPort80        *bool     `json:"can_port_80"`
	CertName         *string   `json:"cert_name"`
	InsecureForTests *bool     `json:"insecure_for_tests"`
	RelayEnabled     *bool     `json:"relay_enabled"`
	RelayPort        *int      `json:"relay_port"`
	RelayControlURL  *string   `json:"relay_control_url"`
	RelayHostname    *string   `json:"relay_hostname"`
	RelayTags        *[]string `json:"relay_tags"`
	RelayStatic      *[]string `json:"relay_static_endpoints"`
}
type GroupInput struct {
	Name *string `json:"name"`
	Note *string `json:"note"`
}
type GroupWorkersInput struct {
	WorkerIDs *[]uint `json:"worker_ids"`
}
type SettingsInput struct {
	DERPMapToken       *string `json:"derpmap_token"`
	OmitDefaultRegions *bool   `json:"omit_default_regions"`
}
type AccountInput struct {
	Reason string `json:"reason"`
}
type SyncDevice struct {
	User    string `json:"user"`
	NodeKey string `json:"node_key"`
	Name    string `json:"name"`
	Note    string `json:"note"`
}
type SyncInput struct {
	Source            string       `json:"source"`
	DeactivateMissing bool         `json:"deactivate_missing"`
	Devices           []SyncDevice `json:"devices"`
}
type SyncDeviceResult struct {
	NodeKey string `json:"node_key"`
	Status  string `json:"status"`
	Error   string `json:"error,omitempty"`
}
type SyncResult struct {
	UsersCreated       int                `json:"users_created"`
	DevicesCreated     int                `json:"devices_created"`
	DevicesUpdated     int                `json:"devices_updated"`
	DevicesReactivated int                `json:"devices_reactivated"`
	DevicesDeactivated int                `json:"devices_deactivated"`
	DevicesUnchanged   int                `json:"devices_unchanged"`
	Conflicts          int                `json:"conflicts"`
	Results            []SyncDeviceResult `json:"results"`
	Warnings           []string           `json:"warnings,omitempty"`
}
