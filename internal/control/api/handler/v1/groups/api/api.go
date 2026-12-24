package api

import (
	"net/http"
	"slices"

	httpx "github.com/Sn0wo2/derpctl/internal/common/http"

	"github.com/Sn0wo2/derpctl/internal/control/api/apply"
	"github.com/Sn0wo2/derpctl/internal/control/api/view"
	"github.com/Sn0wo2/derpctl/internal/storage"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/labstack/echo/v5"
	"gorm.io/gorm"
)

var groupEditColumns = []string{"name", "note"}

type Handler struct {
	DB     *gorm.DB
	Source view.Source
}

func New(db *gorm.DB, h view.Source) *Handler { return &Handler{DB: db, Source: h} }
func (h *Handler) Register(g *echo.Group) {
	crud := httpx.CRUD{Changed: h.Source.Changed}
	views := view.View{DB: h.DB, Source: h.Source}

	g.GET("/groups", func(c *echo.Context) error { return crud.List(c, h.DB, views.Groups, "id", nil, "name", "note") })
	g.POST("/groups", func(c *echo.Context) error { return crud.Create(c, h.DB, storage.Group{}, apply.Group, views.Groups) })
	g.GET("/groups/:id", func(c *echo.Context) error { return crud.Get(c, h.DB, views.Groups) })
	g.PATCH("/groups/:id", func(c *echo.Context) error { return crud.Patch(c, h.DB, groupEditColumns, apply.Group, views.Groups) })
	g.DELETE("/groups/:id", func(c *echo.Context) error {
		return crud.Delete[storage.Group](c, h.DB, func(tx *gorm.DB, id uint) error {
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

		ids := slices.Compact(slices.Sorted(slices.Values(*in.WorkerIDs)))

		err = h.DB.Transaction(func(tx *gorm.DB) error {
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

			for _, workerID := range ids {
				if err := tx.Create(&storage.GroupWorker{GroupID: id, WorkerID: workerID}).Error; err != nil {
					return err
				}
			}

			return nil
		})
		if err != nil {
			return err
		}

		h.Source.Changed()

		var group storage.Group
		if err := h.DB.First(&group, id).Error; err != nil {
			return err
		}

		views, err := view.View{DB: h.DB, Source: h.Source}.Groups([]storage.Group{group})
		if err != nil {
			return err
		}

		return c.JSON(http.StatusOK, views[0])
	})
}
