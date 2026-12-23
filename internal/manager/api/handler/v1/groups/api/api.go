package api

import (
	"net/http"
	"slices"

	"github.com/Sn0wo2/derpctl/internal/hub"
	"github.com/Sn0wo2/derpctl/internal/manager/api/apply"
	"github.com/Sn0wo2/derpctl/internal/manager/api/view"
	"github.com/Sn0wo2/derpctl/internal/store"
	"github.com/Sn0wo2/derpctl/internal/utils"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/labstack/echo/v5"
	"gorm.io/gorm"
)

var groupEditColumns = []string{"name", "note"}

type Handler struct {
	DB  *gorm.DB
	Hub *hub.Hub
}

func New(db *gorm.DB, h *hub.Hub) *Handler { return &Handler{DB: db, Hub: h} }
func (h *Handler) Register(g *echo.Group) {
	crud := utils.CRUD{Changed: h.Hub.Changed}
	views := view.View{DB: h.DB, Hub: h.Hub}

	g.GET("/groups", func(c *echo.Context) error { return crud.List(c, h.DB, views.Groups, "id", nil, "name", "note") })
	g.POST("/groups", func(c *echo.Context) error { return crud.Create(c, h.DB, store.Group{}, apply.Group, views.Groups) })
	g.GET("/groups/:id", func(c *echo.Context) error { return crud.Get(c, h.DB, views.Groups) })
	g.PATCH("/groups/:id", func(c *echo.Context) error { return crud.Patch(c, h.DB, groupEditColumns, apply.Group, views.Groups) })
	g.DELETE("/groups/:id", func(c *echo.Context) error {
		return crud.Delete[store.Group](c, h.DB, func(tx *gorm.DB, id uint) error {
			if err := tx.Model(&store.User{}).Where("group_id = ?", id).Update("group_id", nil).Error; err != nil {
				return err
			}

			return tx.Where("group_id = ?", id).Delete(&store.GroupWorker{}).Error
		})
	})
	g.PUT("/groups/:id/workers", func(c *echo.Context) error {
		id, err := (utils.CRUD{}).ID(c)
		if err != nil {
			return err
		}

		var in wire.GroupWorkersInput
		if err := (utils.HTTP{}).Bind(c, &in); err != nil {
			return err
		}

		if in.WorkerIDs == nil {
			return utils.HTTP{}.Invalid("worker_ids is required ([] clears all grants)")
		}

		ids := slices.Compact(slices.Sorted(slices.Values(*in.WorkerIDs)))

		err = h.DB.Transaction(func(tx *gorm.DB) error {
			if err := tx.Select("id").First(&store.Group{}, id).Error; err != nil {
				return err
			}

			if len(ids) > 0 {
				var found int64
				if err := tx.Model(&store.Worker{}).Where("id IN ?", ids).Count(&found).Error; err != nil {
					return err
				}

				if int(found) != len(ids) {
					return utils.HTTP{}.Invalid("worker_ids contains unknown workers")
				}
			}

			if err := tx.Where("group_id = ?", id).Delete(&store.GroupWorker{}).Error; err != nil {
				return err
			}

			for _, workerID := range ids {
				if err := tx.Create(&store.GroupWorker{GroupID: id, WorkerID: workerID}).Error; err != nil {
					return err
				}
			}

			return nil
		})
		if err != nil {
			return err
		}

		h.Hub.Changed()

		var group store.Group
		if err := h.DB.First(&group, id).Error; err != nil {
			return err
		}

		views, err := view.View{DB: h.DB, Hub: h.Hub}.Groups([]store.Group{group})
		if err != nil {
			return err
		}

		return c.JSON(http.StatusOK, views[0])
	})
}
