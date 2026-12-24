package api

import (
	httpx "github.com/Sn0wo2/derpctl/internal/common/http"

	"github.com/Sn0wo2/derpctl/internal/control/api/apply"
	"github.com/Sn0wo2/derpctl/internal/control/api/view"
	"github.com/Sn0wo2/derpctl/internal/storage"
	"github.com/labstack/echo/v5"
	"gorm.io/gorm"
)

type Handler struct {
	DB     *gorm.DB
	Source view.Source
}

func New(db *gorm.DB, h view.Source) *Handler { return &Handler{DB: db, Source: h} }
func (h *Handler) Register(g *echo.Group) {
	crud := httpx.CRUD{Changed: h.Source.Changed}
	views := view.View{DB: h.DB, Source: h.Source}

	g.GET("/workers", func(c *echo.Context) error {
		return crud.List(c, h.DB, views.Workers, "id", nil, "name", "host_name", "region_code", "region_name")
	})
	g.POST("/workers", func(c *echo.Context) error {
		return crud.Create(c, h.DB, storage.Worker{Enabled: true}, apply.Worker, views.Workers)
	})
	g.GET("/workers/:id", func(c *echo.Context) error { return crud.Get(c, h.DB, views.Workers) })
	g.PATCH("/workers/:id", func(c *echo.Context) error {
		return crud.Patch(c, h.DB, apply.WorkerColumns, apply.Worker, views.Workers)
	})
	g.DELETE("/workers/:id", func(c *echo.Context) error {
		return crud.Delete[storage.Worker](c, h.DB, func(tx *gorm.DB, id uint) error {
			if err := tx.Where("worker_id = ?", id).Delete(&storage.IngestCursor{}).Error; err != nil {
				return err
			}

			return tx.Where("worker_id = ?", id).Delete(&storage.GroupWorker{}).Error
		})
	})
}
