package manager

import (
	"cmp"
	"slices"
	"strings"

	"gorm.io/gorm"
)

const (
	defaultLimit = 1000
	maxLimit     = 5000
	inChunk      = 500
)

var likeEscaper = strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)

type nameRow struct {
	ID   uint
	Name string
}

func findIn[T any, K cmp.Ordered](tx *gorm.DB, column string, keys []K, columns ...string) ([]T, error) {
	tx = tx.Session(&gorm.Session{})

	var out []T

	for chunk := range slices.Chunk(slices.Compact(slices.Sorted(slices.Values(keys))), inChunk) {
		q := tx
		if len(columns) > 0 {
			q = q.Select(columns)
		}

		var rows []T
		if err := q.Where(column+" IN ?", chunk).Find(&rows).Error; err != nil {
			return nil, err
		}

		out = append(out, rows...)
	}

	return out, nil
}

func (m *Manager) names(table string, ids []uint) (map[uint]string, error) {
	rows, err := findIn[nameRow](m.db.Table(table), "id", ids, "id", "name")
	if err != nil {
		return nil, err
	}

	names := make(map[uint]string, len(rows))
	for _, row := range rows {
		names[row.ID] = row.Name
	}

	return names, nil
}

func ensureAffected(res *gorm.DB) error {
	if res.Error != nil {
		return res.Error
	}

	if res.RowsAffected == 0 {
		return errNotFound
	}

	return nil
}

func ensureFree(tx *gorm.DB, model any, id uint, column string, value any, what string) error {
	var n int64

	if err := tx.Model(model).Where(column+" = ?", value).Where("id <> ?", id).Count(&n).Error; err != nil {
		return err
	}

	if n > 0 {
		return conflict("%s already exists", what)
	}

	return nil
}
