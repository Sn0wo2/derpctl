package manager

import (
	"errors"
	"net/http"
	"slices"
	"strings"

	"gorm.io/gorm"

	"github.com/Sn0wo2/derpctl/internal/store"
)

var groupEditColumns = []string{"name", "note"}

type groupInput struct {
	Name *string `json:"name"`
	Note *string `json:"note"`
}

func (in *groupInput) apply(tx *gorm.DB, g *store.Group) error {
	assign(&g.Name, in.Name)
	assign(&g.Note, in.Note)

	g.Name = strings.TrimSpace(g.Name)
	if g.Name == "" {
		return invalid("name is required")
	}

	return ensureFree(tx, &store.Group{}, g.ID, "name", g.Name, "group name")
}

func requireGroup(tx *gorm.DB, id *uint) error {
	if id == nil {
		return nil
	}

	err := tx.Select("id").First(&store.Group{}, *id).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return invalid("group_id %d does not exist", *id)
	}

	return err
}

type groupView struct {
	store.Group
	Users     int64  `json:"users"`
	WorkerIDs []uint `json:"worker_ids"`
}

func (m *Manager) groupViews(groups []store.Group) ([]groupView, error) {
	ids := pluck(groups, func(g store.Group) uint { return g.ID })

	type count struct {
		GroupID uint
		N       int64
	}

	var counts []count

	if err := m.db.Model(&store.User{}).Where("group_id IN ?", ids).
		Group("group_id").Select("group_id", "COUNT(*) AS n").Scan(&counts).Error; err != nil {
		return nil, err
	}

	users := make(map[uint]int64, len(counts))
	for _, c := range counts {
		users[c.GroupID] = c.N
	}

	grants, err := findIn[store.GroupWorker](m.db, "group_id", ids)
	if err != nil {
		return nil, err
	}

	workers := make(map[uint][]uint, len(grants))
	for _, g := range grants {
		workers[g.GroupID] = append(workers[g.GroupID], g.WorkerID)
	}

	views := make([]groupView, len(groups))
	for i, g := range groups {
		workerIDs := workers[g.ID]
		if workerIDs == nil {
			workerIDs = []uint{}
		}

		slices.Sort(workerIDs)
		views[i] = groupView{Group: g, Users: users[g.ID], WorkerIDs: workerIDs}
	}

	return views, nil
}

func (m *Manager) setGroupWorkers(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r)
	if err != nil {
		return err
	}

	var in struct {
		WorkerIDs *[]uint `json:"worker_ids"`
	}

	if err := decode(w, r, &in); err != nil {
		return err
	}

	if in.WorkerIDs == nil {
		return invalid("worker_ids is required ([] clears all grants)")
	}

	ids := slices.Compact(slices.Sorted(slices.Values(*in.WorkerIDs)))

	err = m.db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Select("id").First(&store.Group{}, id).Error; err != nil {
			return err
		}

		if len(ids) > 0 {
			var found int64
			if err := tx.Model(&store.Worker{}).Where("id IN ?", ids).Count(&found).Error; err != nil {
				return err
			}

			if int(found) != len(ids) {
				return invalid("worker_ids contains unknown workers")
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

	m.hub.Changed()

	var group store.Group
	if err := m.db.First(&group, id).Error; err != nil {
		return err
	}

	return writeView(w, http.StatusOK, m.groupViews, group)
}

func detachGroup(tx *gorm.DB, id uint) error {
	if err := tx.Model(&store.User{}).Where("group_id = ?", id).Update("group_id", nil).Error; err != nil {
		return err
	}

	return tx.Where("group_id = ?", id).Delete(&store.GroupWorker{}).Error
}
