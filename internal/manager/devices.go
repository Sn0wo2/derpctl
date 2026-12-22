package manager

import (
	"errors"
	"net/http"
	"slices"
	"strings"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/Sn0wo2/derpctl/internal/store"
	"github.com/Sn0wo2/derpctl/internal/wire"
)

var deviceColumns = slices.Concat([]string{"user_id", "name", "node_key", "note", "expires_at", "quota_period_start"}, limitColumns)

type deviceInput struct {
	NodeKey   *string             `json:"node_key"`
	UserID    optional[uint]      `json:"user_id"`
	Name      *string             `json:"name"`
	Note      *string             `json:"note"`
	ExpiresAt optional[time.Time] `json:"expires_at"`
	limitsInput
}

func (in *deviceInput) apply(tx *gorm.DB, d *store.Device) error {
	if in.NodeKey != nil {
		key, err := store.NormalizeNodeKey(*in.NodeKey)
		if err != nil {
			return invalid("invalid node_key: %v", err)
		}

		if key != d.NodeKey {
			if d.Source != store.SourceManual {
				return invalid("node_key can only be changed for manual devices")
			}

			if err := ensureFree(tx, &store.Device{}, d.ID, "node_key", key, "node_key"); err != nil {
				return err
			}

			d.NodeKey = key
		}
	}

	if d.NodeKey == "" {
		return invalid("node_key is required")
	}

	if in.UserID.set {
		if err := requireUser(tx, in.UserID.value); err != nil {
			return err
		}

		d.UserID = in.UserID.value
	}

	assign(&d.Name, in.Name)
	assign(&d.Note, in.Note)

	d.Name = strings.TrimSpace(d.Name)

	if in.ExpiresAt.set {
		d.ExpiresAt = toUTC(in.ExpiresAt.value)
	}

	return in.limitsInput.apply(&d.Limits, &d.Usage)
}

func requireUser(tx *gorm.DB, id *uint) error {
	if id == nil {
		return nil
	}

	err := tx.Select("id").First(&store.User{}, *id).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return invalid("user_id %d does not exist", *id)
	}

	return err
}

type deviceView struct {
	store.Device
	UserName      string `json:"user_name"`
	Connections   int    `json:"connections"`
	QuotaExceeded bool   `json:"quota_exceeded"`
	Allowed       bool   `json:"allowed"`
}

func (m *Manager) deviceViews(devices []store.Device) ([]deviceView, error) {
	var userIDs []uint

	for _, d := range devices {
		if d.UserID != nil {
			userIDs = append(userIDs, *d.UserID)
		}
	}

	rows, err := findIn[store.User](m.db, "id", userIDs)
	if err != nil {
		return nil, err
	}

	users := make(map[uint]*store.User, len(rows))
	for i := range rows {
		users[rows[i].ID] = &rows[i]
	}

	live := countBy(m.hub.Live(), func(c wire.LiveConn) string { return c.NodeKey })
	now := time.Now()
	views := make([]deviceView, len(devices))

	for i, d := range devices {
		var user *store.User
		if d.UserID != nil {
			user = users[*d.UserID]
		}

		views[i] = deviceView{
			Device:        d,
			Connections:   live[d.NodeKey],
			QuotaExceeded: d.Exceeded(d.Usage),
			Allowed:       d.Allowed(user, now),
		}

		if user != nil {
			views[i].UserName = user.Name
		}
	}

	return views, nil
}

func (m *Manager) listDevices(tx *gorm.DB) apiFunc {
	return crudList(tx, "id", m.deviceViews, "name", "note", "node_key")
}

type bulkInput struct {
	UserID  optional[uint] `json:"user_id"`
	Devices []struct {
		NodeKey string `json:"node_key"`
		Name    string `json:"name"`
		Note    string `json:"note"`
	} `json:"devices"`
}

type bulkResult struct {
	NodeKey string `json:"node_key"`
	Status  string `json:"status"`
	Error   string `json:"error"`
}

func (m *Manager) bulkDevices(w http.ResponseWriter, r *http.Request) error {
	var in bulkInput
	if err := decode(w, r, &in); err != nil {
		return err
	}

	results := make([]bulkResult, 0, len(in.Devices))
	changed := false

	err := m.db.Transaction(func(tx *gorm.DB) error {
		if err := requireUser(tx, in.UserID.value); err != nil {
			return err
		}

		for _, entry := range in.Devices {
			key, err := store.NormalizeNodeKey(entry.NodeKey)
			if err != nil {
				results = append(results, bulkResult{NodeKey: strings.TrimSpace(entry.NodeKey), Status: "invalid", Error: err.Error()})

				continue
			}

			device := store.Device{
				UserID:  in.UserID.value,
				Name:    strings.TrimSpace(entry.Name),
				NodeKey: key,
				Note:    entry.Note,
				Source:  store.SourceManual,
				Active:  true,
				Limits:  store.Limits{}.WithDefaults(),
			}

			created := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&device)
			if created.Error != nil {
				return created.Error
			}

			status := "exists"
			if created.RowsAffected > 0 {
				status, changed = "created", true
			}

			results = append(results, bulkResult{NodeKey: key, Status: status})
		}

		return nil
	})
	if err != nil {
		return err
	}

	if changed {
		m.hub.Changed()
	}

	writeJSON(w, http.StatusOK, results)

	return nil
}
