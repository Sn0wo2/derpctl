package workers

import (
	"github.com/Sn0wo2/derpctl/internal/control/api/apply"
	"github.com/Sn0wo2/derpctl/internal/control/api/httpx"
	"github.com/Sn0wo2/derpctl/internal/control/api/view"
	"github.com/Sn0wo2/derpctl/internal/storage"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/labstack/echo/v5"
	"gorm.io/gorm"
)

func Register(g *echo.Group, views view.View, localID uint) {
	crud := httpx.CRUD{Changed: views.Source.Changed}

	g.GET("/workers", func(c *echo.Context) error {
		return crud.List(c, views.DB, views.Workers, "id", nil, "name", "host_name", "region_code", "region_name")
	})
	g.POST("/workers", func(c *echo.Context) error {
		return crud.Create(c, views.DB, storage.Worker{Enabled: true}, apply.Worker, views.Workers)
	})
	g.GET("/workers/:id", func(c *echo.Context) error { return crud.Get(c, views.DB, views.Workers) })
	g.PATCH("/workers/:id", func(c *echo.Context) error {
		return crud.Patch(c, views.DB, apply.WorkerColumns, func(in *wire.WorkerInput, tx *gorm.DB, w *storage.Worker) error {
			if err := apply.Worker(in, tx, w); err != nil {
				return err
			}

			if w.ID == localID && w.Name != "local" {
				return httpx.Invalid("cannot rename the running worker")
			}

			return nil
		}, views.Workers)
	})
	g.DELETE("/workers/:id", func(c *echo.Context) error {
		return crud.Delete[storage.Worker](c, views.DB, func(tx *gorm.DB, id uint) error {
			if id == localID {
				return httpx.Invalid("cannot delete the running worker")
			}

			if err := tx.Where("worker_id = ?", id).Delete(&storage.IngestCursor{}).Error; err != nil {
				return err
			}

			return tx.Where("worker_id = ?", id).Delete(&storage.GroupWorker{}).Error
		})
	})
}
