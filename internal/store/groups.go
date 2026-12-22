package store

import "time"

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
