package wire

import "time"

const (
	PathWorkerInfo    = "/worker/v1/info"
	PathWorkerPolicy  = "/worker/v1/policy"
	PathWorkerRecords = "/worker/v1/records"
	PathWorkerAck     = "/worker/v1/ack"

	KindTraffic = "traffic"
	KindSession = "session"

	TransportRelay     = "relay"
	TransportTCP       = "tcp"
	TransportWebSocket = "websocket"
)

type Policy struct {
	Revision int64          `json:"revision"`
	Devices  []DevicePolicy `json:"devices"`
	Relay    *RelayConfig   `json:"relay,omitempty"`
}

type RelayConfig struct {
	Enabled     bool     `json:"enabled"`
	Port        int      `json:"port"`
	ControlURL  string   `json:"control_url,omitempty"`
	Hostname    string   `json:"hostname,omitempty"`
	Tags        []string `json:"tags,omitempty"`
	StaticAddrs []string `json:"static_endpoints,omitempty"`
}

type DevicePolicy struct {
	NodeKey     string     `json:"node_key"`
	DeviceID    uint       `json:"device_id"`
	UserID      uint       `json:"user_id,omitempty"`
	RateUpBps   int64      `json:"rate_up_bps,omitempty"`
	RateDownBps int64      `json:"rate_down_bps,omitempty"`
	ValidUntil  *time.Time `json:"valid_until,omitempty"`
	KickSeq     int64      `json:"kick_seq,omitempty"`
}

type WorkerInfo struct {
	Version         string    `json:"version"`
	PublicKey       string    `json:"public_key"`
	BootID          string    `json:"boot_id"`
	StartedAt       time.Time `json:"started_at"`
	AppliedRevision int64     `json:"applied_revision"`
}

type Record struct {
	Transport string     `json:"transport,omitempty"`
	Seq       int64      `gorm:"primaryKey;autoIncrement:false" json:"seq"`
	Kind      string     `json:"kind"`
	At        time.Time  `json:"at"`
	NodeKey   string     `json:"node_key"`
	Up        int64      `json:"up"`
	Down      int64      `json:"down"`
	ConnID    string     `json:"conn_id,omitempty"`
	Remote    string     `json:"remote,omitempty"`
	StartedAt *time.Time `json:"started_at,omitempty"`
	Reason    string     `json:"reason,omitempty"`
}

type Conn struct {
	ID        string    `json:"id"`
	NodeKey   string    `json:"node_key"`
	Remote    string    `json:"remote"`
	Transport string    `json:"transport"`
	StartedAt time.Time `json:"started_at"`
	Up        int64     `json:"up"`
	Down      int64     `json:"down"`
}

type RecordsResponse struct {
	StreamID string     `json:"stream_id"`
	Info     WorkerInfo `json:"info"`
	Records  []Record   `json:"records"`
	Conns    []Conn     `json:"conns"`
}

type AckRequest struct {
	Seq int64 `json:"seq"`
}

type LiveConn struct {
	WorkerID uint `json:"worker_id"`
	Conn
}
