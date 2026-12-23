package api

import (
	"github.com/Sn0wo2/derpctl/internal/hub"
	"github.com/Sn0wo2/derpctl/internal/manager/api/apply"
	"github.com/Sn0wo2/derpctl/internal/manager/api/view"
	"github.com/Sn0wo2/derpctl/internal/store"
	"github.com/Sn0wo2/derpctl/internal/utils"
	"github.com/labstack/echo/v5"
	"gorm.io/gorm"
)

type Handler struct {
	DB  *gorm.DB
	Hub *hub.Hub
}

func New(db *gorm.DB, h *hub.Hub) *Handler { return &Handler{DB: db, Hub: h} }
func (h *Handler) Register(g *echo.Group) {
	crud := utils.CRUD{Changed: h.Hub.Changed}
	views := view.View{DB: h.DB, Hub: h.Hub}

	g.GET("/workers", func(c *echo.Context) error {
		return crud.List(c, h.DB, views.Workers, "id", nil, "name", "host_name", "region_code", "region_name")
	})
	g.POST("/workers", func(c *echo.Context) error {
		return crud.Create(c, h.DB, store.Worker{Enabled: true}, apply.Worker, views.Workers)
	})
	g.GET("/workers/:id", func(c *echo.Context) error { return crud.Get(c, h.DB, views.Workers) })
	g.PATCH("/workers/:id", func(c *echo.Context) error {
		return crud.Patch(c, h.DB, apply.WorkerColumns, apply.Worker, views.Workers)
	})
	g.DELETE("/workers/:id", func(c *echo.Context) error {
		return crud.Delete[store.Worker](c, h.DB, func(tx *gorm.DB, id uint) error {
			if err := tx.Where("worker_id = ?", id).Delete(&store.IngestCursor{}).Error; err != nil {
				return err
			}

			return tx.Where("worker_id = ?", id).Delete(&store.GroupWorker{}).Error
		})
	})
}
