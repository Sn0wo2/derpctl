package api

import (
	"slices"

	"github.com/Sn0wo2/derpctl/internal/hub"
	"github.com/Sn0wo2/derpctl/internal/manager/api/apply"
	"github.com/Sn0wo2/derpctl/internal/manager/api/view"
	"github.com/Sn0wo2/derpctl/internal/store"
	"github.com/Sn0wo2/derpctl/internal/utils"
	"github.com/labstack/echo/v5"
	"gorm.io/gorm"
)

var userColumns = slices.Concat([]string{"name", "note", "group_id", "expires_at", "quota_period_start"}, apply.LimitColumns)

type Handler struct {
	DB  *gorm.DB
	Hub *hub.Hub
}

func New(db *gorm.DB, h *hub.Hub) *Handler { return &Handler{DB: db, Hub: h} }
func (h *Handler) Register(g *echo.Group) {
	crud := utils.CRUD{Changed: h.Hub.Changed}
	views := view.View{DB: h.DB, Hub: h.Hub}

	g.GET("/users", func(c *echo.Context) error { return crud.List(c, h.DB, views.Users, "id", nil, "name", "note") })
	g.POST("/users", func(c *echo.Context) error {
		return crud.Create(c, h.DB, store.User{Source: store.SourceManual}, apply.User, views.Users)
	})
	g.GET("/users/:id", func(c *echo.Context) error { return crud.Get(c, h.DB, views.Users) })
	g.PATCH("/users/:id", func(c *echo.Context) error { return crud.Patch(c, h.DB, userColumns, apply.User, views.Users) })
	g.DELETE("/users/:id", func(c *echo.Context) error {
		return crud.Delete[store.User](c, h.DB, func(tx *gorm.DB, id uint) error {
			return tx.Model(&store.Device{}).Where("user_id = ?", id).Update("user_id", nil).Error
		})
	})
	g.GET("/users/:id/devices", func(c *echo.Context) error {
		id, err := (utils.CRUD{}).ID(c)
		if err != nil {
			return err
		}

		if err := h.DB.Select("id").First(&store.User{}, id).Error; err != nil {
			return err
		}

		return crud.List(c, h.DB, views.Devices, "id", func(q *gorm.DB) *gorm.DB { return q.Where("user_id = ?", id) }, "name", "note", "node_key")
	})

	for _, action := range []string{"ban", "unban", "kick", "reset-quota"} {
		g.POST("/users/:id/"+action, func(c *echo.Context) error {
			if err := apply.Act[store.User](h.DB, c, action); err != nil {
				return err
			}

			h.Hub.Changed()

			return crud.Get(c, h.DB, views.Users)
		})
	}
}
