package wire

import "time"

const (
	MaxRecords = 2000

	KindTraffic = "traffic"
	KindSession = "session"

	TransportRelay = "relay"
)

type WorkerInfo struct {
	Version         string `json:"version"`
	PublicKey       string `json:"public_key"`
	AppliedRevision int64  `json:"applied_revision"`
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

type LiveConn struct {
	WorkerID  uint      `json:"worker_id"`
	ID        string    `json:"id"`
	NodeKey   string    `json:"node_key"`
	Remote    string    `json:"remote"`
	Transport string    `json:"transport"`
	StartedAt time.Time `json:"started_at"`
	Up        int64     `json:"up"`
	Down      int64     `json:"down"`
}
