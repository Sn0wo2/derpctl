package api

import (
	"cmp"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/Sn0wo2/derpctl/internal/hub"
	"github.com/Sn0wo2/derpctl/internal/manager/api/apply"
	"github.com/Sn0wo2/derpctl/internal/manager/api/view"
	"github.com/Sn0wo2/derpctl/internal/store"
	"github.com/Sn0wo2/derpctl/internal/utils"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/labstack/echo/v5"
	"gorm.io/gorm"
)

const maxSyncWarnings = 50

var deviceColumns = slices.Concat([]string{"user_id", "name", "node_key", "note", "expires_at", "quota_period_start"}, apply.LimitColumns)

type Handler struct {
	DB  *gorm.DB
	Hub *hub.Hub
}

func New(db *gorm.DB, h *hub.Hub) *Handler { return &Handler{DB: db, Hub: h} }
func (h *Handler) Register(g *echo.Group) {
	crud := utils.CRUD{Changed: h.Hub.Changed}
	views := view.View{DB: h.DB, Hub: h.Hub}

	g.GET("/devices", func(c *echo.Context) error {
		return crud.List(c, h.DB, views.Devices, "id", nil, "name", "note", "node_key")
	})
	g.POST("/devices", func(c *echo.Context) error {
		return crud.Create(c, h.DB, store.Device{Source: store.SourceManual, Active: true}, apply.Device, views.Devices)
	})
	g.POST("/devices/sync", func(c *echo.Context) error {
		var in wire.SyncInput
		if err := (utils.HTTP{}).Bind(c, &in); err != nil {
			return err
		}

		in.Source = strings.TrimSpace(in.Source)
		if in.Source == "" || len(in.Source) > 16 {
			return utils.HTTP{}.Invalid("source is required and must be at most 16 bytes")
		}

		type entry struct {
			key, user, name, note string
		}

		res := wire.SyncResult{Results: make([]wire.SyncDeviceResult, 0, len(in.Devices))}
		entries := make([]entry, 0, len(in.Devices))
		listed := make(map[string]bool, len(in.Devices))
		present := make(map[string]bool, len(in.Devices))
		warn := func(format string, args ...any) {
			if len(res.Warnings) < maxSyncWarnings {
				res.Warnings = append(res.Warnings, fmt.Sprintf(format, args...))
			}
		}

		for _, d := range in.Devices {
			key, err := store.NormalizeNodeKey(strings.TrimSpace(d.NodeKey))
			if err != nil {
				res.Results = append(res.Results, wire.SyncDeviceResult{NodeKey: strings.TrimSpace(d.NodeKey), Status: "invalid", Error: err.Error()})

				continue
			}

			listed[key] = true

			user := strings.TrimSpace(d.User)
			if user == "" {
				res.Results = append(res.Results, wire.SyncDeviceResult{NodeKey: key, Status: "invalid", Error: "user is required"})

				continue
			}

			if present[key] {
				res.Results = append(res.Results, wire.SyncDeviceResult{NodeKey: key, Status: "duplicate", Error: "node key appears more than once"})

				continue
			}

			present[key] = true
			entries = append(entries, entry{key: key, user: user, name: strings.TrimSpace(d.Name), note: d.Note})
		}

		var active int64
		if err := h.DB.Model(&store.Device{}).Where("source = ? AND active = ?", in.Source, true).Count(&active).Error; err != nil {
			return err
		}

		if len(in.Devices) > 0 && len(entries) == 0 && active > 0 {
			return utils.HTTP{}.Invalid("no usable devices in the request, refusing to deactivate %d active %q devices", active, in.Source)
		}

		err := h.DB.Transaction(func(tx *gorm.DB) error {
			users := make(map[string]uint, len(entries))
			for _, e := range entries {
				var d store.Device

				lookup := tx.Where("node_key = ?", e.key).First(&d).Error
				switch {
				case lookup != nil && !errors.Is(lookup, gorm.ErrRecordNotFound):
					return lookup
				case lookup == nil && d.Source != in.Source:
					res.Conflicts++
					msg := fmt.Sprintf("device %s already belongs to source %q (#%d)", e.key, d.Source, d.ID)
					warn("%s", msg)
					res.Results = append(res.Results, wire.SyncDeviceResult{NodeKey: e.key, Status: "conflict", Error: msg})

					continue
				}

				userID, ok := users[e.user]
				if !ok {
					var u store.User

					err := tx.Where("name = ?", e.user).First(&u).Error
					switch {
					case errors.Is(err, gorm.ErrRecordNotFound):
						limits := store.Limits{}.WithDefaults()

						u = store.User{
							Name:             e.user,
							Source:           in.Source,
							Limits:           limits,
							QuotaPeriodStart: store.PeriodStart(limits.QuotaReset, limits.QuotaResetDay, time.Now()),
						}
						if err := tx.Create(&u).Error; err != nil {
							return err
						}

						res.UsersCreated++
					case err != nil:
						return err
					}

					users[e.user] = u.ID
					userID = u.ID
				}

				switch {
				case errors.Is(lookup, gorm.ErrRecordNotFound):
					d = store.Device{
						UserID:  &userID,
						Name:    cmp.Or(e.name, e.key),
						NodeKey: e.key,
						Note:    e.note,
						Source:  in.Source,
						Active:  true,
						Limits:  store.Limits{}.WithDefaults(),
					}
					if err := tx.Create(&d).Error; err != nil {
						return err
					}

					res.DevicesCreated++
					res.Results = append(res.Results, wire.SyncDeviceResult{NodeKey: e.key, Status: "created"})
				default:
					updated, reactivated := false, false
					if e.name != "" && d.Name != e.name {
						d.Name, updated = e.name, true
					}

					if d.UserID == nil || *d.UserID != userID {
						d.UserID, updated = &userID, true
					}

					if !d.Active {
						d.Active, reactivated = true, true
					}

					status := "unchanged"

					switch {
					case reactivated:
						status = "reactivated"
						res.DevicesReactivated++
					case updated:
						status = "updated"
						res.DevicesUpdated++
					default:
						res.DevicesUnchanged++
					}

					if updated || reactivated {
						if err := tx.Model(&d).Select("Name", "UserID", "Active").Updates(&d).Error; err != nil {
							return err
						}
					}

					res.Results = append(res.Results, wire.SyncDeviceResult{NodeKey: e.key, Status: status})
				}
			}

			if in.DeactivateMissing {
				var stale []store.Device
				if err := tx.Where("source = ? AND active = ?", in.Source, true).Find(&stale).Error; err != nil {
					return err
				}

				for i := range stale {
					if listed[stale[i].NodeKey] {
						continue
					}

					if err := tx.Model(&stale[i]).Update("active", false).Error; err != nil {
						return err
					}

					res.DevicesDeactivated++
					res.Results = append(res.Results, wire.SyncDeviceResult{NodeKey: stale[i].NodeKey, Status: "deactivated"})
				}
			}

			return nil
		})
		if err != nil {
			return err
		}

		if res.UsersCreated+res.DevicesCreated+res.DevicesUpdated+res.DevicesReactivated+res.DevicesDeactivated > 0 {
			h.Hub.Changed()
		}

		return c.JSON(http.StatusOK, res)
	})
	g.GET("/devices/:id", func(c *echo.Context) error { return crud.Get(c, h.DB, views.Devices) })
	g.PATCH("/devices/:id", func(c *echo.Context) error { return crud.Patch(c, h.DB, deviceColumns, apply.Device, views.Devices) })
	g.DELETE("/devices/:id", func(c *echo.Context) error { return crud.Delete[store.Device](c, h.DB, nil) })

	for _, action := range []string{"ban", "unban", "kick", "reset-quota"} {
		g.POST("/devices/:id/"+action, func(c *echo.Context) error {
			if err := apply.Act[store.Device](h.DB, c, action); err != nil {
				return err
			}

			h.Hub.Changed()

			return crud.Get(c, h.DB, views.Devices)
		})
	}
}
