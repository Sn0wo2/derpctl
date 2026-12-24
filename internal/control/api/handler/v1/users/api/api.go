package api

import (
	"slices"

	httpx "github.com/Sn0wo2/derpctl/internal/common/http"

	"github.com/Sn0wo2/derpctl/internal/control/api/apply"
	"github.com/Sn0wo2/derpctl/internal/control/api/view"
	"github.com/Sn0wo2/derpctl/internal/storage"
	"github.com/labstack/echo/v5"
	"gorm.io/gorm"
)

var userColumns = slices.Concat([]string{"name", "note", "group_id", "expires_at", "quota_period_start"}, apply.LimitColumns)

type Handler struct {
	DB     *gorm.DB
	Source view.Source
}

func New(db *gorm.DB, h view.Source) *Handler { return &Handler{DB: db, Source: h} }
func (h *Handler) Register(g *echo.Group) {
	crud := httpx.CRUD{Changed: h.Source.Changed}
	views := view.View{DB: h.DB, Source: h.Source}

	g.GET("/users", func(c *echo.Context) error { return crud.List(c, h.DB, views.Users, "id", nil, "name", "note") })
	g.POST("/users", func(c *echo.Context) error {
		return crud.Create(c, h.DB, storage.User{Source: storage.SourceManual}, apply.User, views.Users)
	})
	g.GET("/users/:id", func(c *echo.Context) error { return crud.Get(c, h.DB, views.Users) })
	g.PATCH("/users/:id", func(c *echo.Context) error { return crud.Patch(c, h.DB, userColumns, apply.User, views.Users) })
	g.DELETE("/users/:id", func(c *echo.Context) error {
		return crud.Delete[storage.User](c, h.DB, func(tx *gorm.DB, id uint) error {
			return tx.Model(&storage.Device{}).Where("user_id = ?", id).Update("user_id", nil).Error
		})
	})
	g.GET("/users/:id/devices", func(c *echo.Context) error {
		id, err := httpx.ID(c)
		if err != nil {
			return err
		}

		if err := h.DB.Select("id").First(&storage.User{}, id).Error; err != nil {
			return err
		}

		return crud.List(c, h.DB, views.Devices, "id", func(q *gorm.DB) *gorm.DB { return q.Where("user_id = ?", id) }, "name", "note", "node_key")
	})

	for _, action := range []string{"ban", "unban", "kick", "reset-quota"} {
		g.POST("/users/:id/"+action, func(c *echo.Context) error {
			if err := apply.Act[storage.User](h.DB, c, action); err != nil {
				return err
			}

			h.Source.Changed()

			return crud.Get(c, h.DB, views.Users)
		})
	}
}
