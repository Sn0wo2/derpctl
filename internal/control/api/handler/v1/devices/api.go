package devices

import (
	"cmp"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/Sn0wo2/derpctl/internal/common"
	"github.com/Sn0wo2/derpctl/internal/control/api/apply"
	"github.com/Sn0wo2/derpctl/internal/control/api/httpx"
	"github.com/Sn0wo2/derpctl/internal/control/api/view"
	"github.com/Sn0wo2/derpctl/internal/storage"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/labstack/echo/v5"
	"gorm.io/gorm"
	"tailscale.com/util/set"
)

var deviceColumns = slices.Concat([]string{"user_id", "name", "node_key", "note", "expires_at", "quota_period_start"}, apply.LimitColumns)

func Register(g *echo.Group, views view.View) {
	crud := httpx.CRUD{Changed: views.Source.Changed}

	g.GET("/devices", func(c *echo.Context) error {
		return crud.List(c, views.DB, views.Devices, "id", nil, "name", "note", "node_key")
	})
	g.POST("/devices", func(c *echo.Context) error {
		return crud.Create(c, views.DB, storage.Device{Source: storage.SourceManual, Active: true}, apply.Device, views.Devices)
	})
	g.POST("/devices/sync", func(c *echo.Context) error {
		var in wire.SyncInput
		if err := httpx.Bind(c, &in); err != nil {
			return err
		}

		in.Source = strings.TrimSpace(in.Source)
		if in.Source == "" || len(in.Source) > 16 {
			return httpx.Invalid("source is required and must be at most 16 bytes")
		}

		type entry struct {
			key, user, name, note string
		}

		res := wire.SyncResult{Results: make([]wire.SyncDeviceResult, 0, len(in.Devices))}
		entries := make([]entry, 0, len(in.Devices))
		listed := make(set.Set[string], len(in.Devices))
		present := make(set.Set[string], len(in.Devices))

		for _, d := range in.Devices {
			key, err := common.NormalizeNodeKey(d.NodeKey)
			if err != nil {
				res.Results = append(res.Results, wire.SyncDeviceResult{NodeKey: strings.TrimSpace(d.NodeKey), Status: "invalid", Error: err.Error()})

				continue
			}

			listed.Add(key)

			user := strings.TrimSpace(d.User)
			if user == "" {
				res.Results = append(res.Results, wire.SyncDeviceResult{NodeKey: key, Status: "invalid", Error: "user is required"})

				continue
			}

			if present.Contains(key) {
				res.Results = append(res.Results, wire.SyncDeviceResult{NodeKey: key, Status: "duplicate", Error: "node key appears more than once"})

				continue
			}

			present.Add(key)
			entries = append(entries, entry{key: key, user: user, name: strings.TrimSpace(d.Name), note: d.Note})
		}

		err := views.DB.Transaction(func(tx *gorm.DB) error {
			keys := make([]string, len(entries))

			names := make([]string, len(entries))
			for i, e := range entries {
				keys[i], names[i] = e.key, e.user
			}

			devices, err := storage.FindIn[storage.Device](tx, "node_key", keys, "id", "node_key", "source", "o_auth_node", "user_id", "name", "active")
			if err != nil {
				return err
			}

			byKey := make(map[string]*storage.Device, len(devices))
			for i := range devices {
				byKey[devices[i].NodeKey] = &devices[i]
			}

			users, err := storage.FindIn[storage.User](tx, "name", names, "id", "name")
			if err != nil {
				return err
			}

			ids := make(map[string]uint, len(users))
			for _, u := range users {
				if id := ids[u.Name]; id == 0 || u.ID < id {
					ids[u.Name] = u.ID
				}
			}

			var newUsers []storage.User

			conflict := func(d *storage.Device) bool {
				return d != nil && (d.OAuthNode != "" || d.Source != in.Source)
			}
			for _, e := range entries {
				if conflict(byKey[e.key]) {
					continue
				}

				if _, exists := ids[e.user]; !exists {
					ids[e.user] = 0
					newUsers = append(newUsers, storage.User{Name: e.user, Source: in.Source, Limits: storage.Limits{}.WithDefaults()})
				}
			}

			if err := tx.CreateInBatches(newUsers, 100).Error; err != nil {
				return err
			}

			res.UsersCreated = len(newUsers)
			for _, u := range newUsers {
				ids[u.Name] = u.ID
			}

			var newDevices []storage.Device

			for _, e := range entries {
				d, userID := byKey[e.key], ids[e.user]

				result := wire.SyncDeviceResult{NodeKey: e.key}
				switch {
				case d == nil:
					newDevices = append(newDevices, storage.Device{
						UserID: &userID, Name: cmp.Or(e.name, e.key), NodeKey: e.key,
						Note: e.note, Source: in.Source, Active: true, Limits: storage.Limits{}.WithDefaults(),
					})
					result.Status = "created"
					res.DevicesCreated++
				case conflict(d):
					result.Status = "conflict"
					result.Error = fmt.Sprintf("device %s already belongs to source %q (#%d)", e.key, d.Source, d.ID)

					res.Conflicts++
					if len(res.Warnings) < 50 {
						res.Warnings = append(res.Warnings, result.Error)
					}
				case d.Active && d.UserID != nil && *d.UserID == userID && (e.name == "" || e.name == d.Name):
					result.Status = "unchanged"
					res.DevicesUnchanged++
				default:
					if d.Active {
						result.Status = "updated"
						res.DevicesUpdated++
					} else {
						result.Status = "reactivated"
						res.DevicesReactivated++
					}

					if err := tx.Model(d).Updates(map[string]any{
						"name": cmp.Or(e.name, d.Name), "user_id": userID, "active": true,
					}).Error; err != nil {
						return err
					}
				}

				res.Results = append(res.Results, result)
			}

			if err := tx.CreateInBatches(newDevices, 100).Error; err != nil {
				return err
			}

			active := tx.Model(&storage.Device{}).Where("COALESCE(o_auth_node, '') = '' AND source = ? AND active = ?", in.Source, true)
			if len(in.Devices) > 0 && (len(entries) == 0 || in.DeactivateMissing && len(entries) == res.Conflicts) {
				var count int64
				if err := active.Count(&count).Error; err != nil {
					return err
				}

				if count > 0 {
					return httpx.Invalid("no accepted devices in the request, refusing to deactivate %d active %q devices", count, in.Source)
				}
			}

			if !in.DeactivateMissing {
				return nil
			}

			var current []storage.Device
			if err := active.Select("id", "node_key").Find(&current).Error; err != nil {
				return err
			}

			var stale []uint

			for _, d := range current {
				if !listed.Contains(d.NodeKey) {
					stale = append(stale, d.ID)
					res.Results = append(res.Results, wire.SyncDeviceResult{NodeKey: d.NodeKey, Status: "deactivated"})
				}
			}

			for batch := range slices.Chunk(stale, 500) {
				if err := tx.Model(&storage.Device{}).Where("id IN ?", batch).Update("active", false).Error; err != nil {
					return err
				}
			}

			res.DevicesDeactivated = len(stale)

			return nil
		})
		if err != nil {
			return err
		}

		if res.UsersCreated+res.DevicesCreated+res.DevicesUpdated+res.DevicesReactivated+res.DevicesDeactivated > 0 {
			views.Source.Changed()
		}

		return c.JSON(http.StatusOK, res)
	})
	g.GET("/devices/:id", func(c *echo.Context) error { return crud.Get(c, views.DB, views.Devices) })
	g.PATCH("/devices/:id", func(c *echo.Context) error {
		return crud.Patch(c, views.DB, deviceColumns, apply.Device, views.Devices)
	})
	g.DELETE("/devices/:id", func(c *echo.Context) error { return crud.Delete[storage.Device](c, views.DB, nil) })

	for _, action := range []string{"ban", "unban", "kick", "reset-quota"} {
		g.POST("/devices/:id/"+action, func(c *echo.Context) error {
			if err := apply.Act[storage.Device](views.DB, c, action); err != nil {
				return err
			}

			views.Source.Changed()

			return crud.Get(c, views.DB, views.Devices)
		})
	}
}
