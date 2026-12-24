package groups

import (
	"slices"

	"github.com/Sn0wo2/derpctl/internal/control/api/apply"
	"github.com/Sn0wo2/derpctl/internal/control/api/httpx"
	"github.com/Sn0wo2/derpctl/internal/control/api/view"
	"github.com/Sn0wo2/derpctl/internal/storage"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/labstack/echo/v5"
	"gorm.io/gorm"
)

var groupEditColumns = []string{"name", "note"}

func Register(g *echo.Group, views view.View) {
	crud := httpx.CRUD{Changed: views.Source.Changed}

	g.GET("/groups", func(c *echo.Context) error { return crud.List(c, views.DB, views.Groups, "id", nil, "name", "note") })
	g.POST("/groups", func(c *echo.Context) error {
		return crud.Create(c, views.DB, storage.Group{}, apply.Group, views.Groups)
	})
	g.GET("/groups/:id", func(c *echo.Context) error { return crud.Get(c, views.DB, views.Groups) })
	g.PATCH("/groups/:id", func(c *echo.Context) error {
		return crud.Patch(c, views.DB, groupEditColumns, apply.Group, views.Groups)
	})
	g.DELETE("/groups/:id", func(c *echo.Context) error {
		return crud.Delete[storage.Group](c, views.DB, func(tx *gorm.DB, id uint) error {
			if err := tx.Model(&storage.User{}).Where("group_id = ?", id).Update("group_id", nil).Error; err != nil {
				return err
			}

			return tx.Where("group_id = ?", id).Delete(&storage.GroupWorker{}).Error
		})
	})
	g.PUT("/groups/:id/workers", func(c *echo.Context) error {
		id, err := httpx.ID(c)
		if err != nil {
			return err
		}

		var in wire.GroupWorkersInput
		if err := httpx.Bind(c, &in); err != nil {
			return err
		}

		if in.WorkerIDs == nil {
			return httpx.Invalid("worker_ids is required ([] clears all grants)")
		}

		slices.Sort(*in.WorkerIDs)
		ids := slices.Compact(*in.WorkerIDs)

		err = views.DB.Transaction(func(tx *gorm.DB) error {
			if err := tx.Select("id").First(&storage.Group{}, id).Error; err != nil {
				return err
			}

			if len(ids) > 0 {
				var found int64
				if err := tx.Model(&storage.Worker{}).Where("id IN ?", ids).Count(&found).Error; err != nil {
					return err
				}

				if int(found) != len(ids) {
					return httpx.Invalid("worker_ids contains unknown workers")
				}
			}

			if err := tx.Where("group_id = ?", id).Delete(&storage.GroupWorker{}).Error; err != nil {
				return err
			}

			if len(ids) == 0 {
				return nil
			}

			grants := make([]storage.GroupWorker, len(ids))
			for i, workerID := range ids {
				grants[i] = storage.GroupWorker{GroupID: id, WorkerID: workerID}
			}

			return tx.CreateInBatches(grants, 400).Error
		})
		if err != nil {
			return err
		}

		views.Source.Changed()

		return crud.Get(c, views.DB, views.Groups)
	})
}
