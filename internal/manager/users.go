package manager

import (
	"net/http"
	"slices"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/Sn0wo2/derpctl/internal/store"
)

var userColumns = slices.Concat([]string{"name", "note", "group_id", "expires_at", "quota_period_start"}, limitColumns)

type userInput struct {
	Name      *string             `json:"name"`
	Note      *string             `json:"note"`
	GroupID   optional[uint]      `json:"group_id"`
	ExpiresAt optional[time.Time] `json:"expires_at"`
	limitsInput
}

func (in *userInput) apply(tx *gorm.DB, u *store.User) error {
	assign(&u.Name, in.Name)
	assign(&u.Note, in.Note)

	u.Name = strings.TrimSpace(u.Name)
	if u.Name == "" {
		return invalid("name is required")
	}

	if in.GroupID.set {
		if err := requireGroup(tx, in.GroupID.value); err != nil {
			return err
		}

		u.GroupID = in.GroupID.value
	}

	if in.ExpiresAt.set {
		u.ExpiresAt = toUTC(in.ExpiresAt.value)
	}

	return in.limitsInput.apply(&u.Limits, &u.Usage)
}

type userView struct {
	store.User
	GroupName     string `json:"group_name,omitempty"`
	Devices       int64  `json:"devices"`
	Connections   int    `json:"connections"`
	QuotaExceeded bool   `json:"quota_exceeded"`
}

func (m *Manager) userViews(users []store.User) ([]userView, error) {
	type count struct {
		UserID uint
		N      int64
	}

	ids := pluck(users, func(u store.User) uint { return u.ID })

	rows, err := findIn[count](m.db.Model(&store.Device{}).Group("user_id"), "user_id", ids, "user_id", "COUNT(*) AS n")
	if err != nil {
		return nil, err
	}

	devices := make(map[uint]int64, len(rows))
	for _, row := range rows {
		devices[row.UserID] = row.N
	}

	var groupIDs []uint

	for _, u := range users {
		if u.GroupID != nil {
			groupIDs = append(groupIDs, *u.GroupID)
		}
	}

	groupRows, err := findIn[store.Group](m.db, "id", groupIDs)
	if err != nil {
		return nil, err
	}

	groups := make(map[uint]string, len(groupRows))
	for _, g := range groupRows {
		groups[g.ID] = g.Name
	}

	live := m.hub.Live()

	refs, err := m.deviceRefs(live)
	if err != nil {
		return nil, err
	}

	connections := map[uint]int{}

	for _, c := range live {
		if d, ok := refs[c.NodeKey]; ok && d.UserID != nil {
			connections[*d.UserID]++
		}
	}

	views := make([]userView, len(users))
	for i, u := range users {
		views[i] = userView{
			User:          u,
			Devices:       devices[u.ID],
			Connections:   connections[u.ID],
			QuotaExceeded: u.Exceeded(u.Usage),
		}

		if u.GroupID != nil {
			views[i].GroupName = groups[*u.GroupID]
		}
	}

	return views, nil
}

func detachDevices(tx *gorm.DB, id uint) error {
	return tx.Model(&store.Device{}).Where("user_id = ?", id).Update("user_id", nil).Error
}

func (m *Manager) listUserDevices(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r)
	if err != nil {
		return err
	}

	if err := m.db.Select("id").First(&store.User{}, id).Error; err != nil {
		return err
	}

	return m.listDevices(m.db.Where("user_id = ?", id))(w, r)
}
