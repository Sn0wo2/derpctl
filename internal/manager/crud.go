package manager

import (
	"net/http"
	"slices"
	"strconv"
	"strings"

	"gorm.io/gorm"
)

func writeView[T, V any](w http.ResponseWriter, status int, view func([]T) ([]V, error), row T) error {
	views, err := view([]T{row})
	if err != nil {
		return err
	}

	writeJSON(w, status, views[0])

	return nil
}

func crudGet[T, V any](m *Manager, view func([]T) ([]V, error)) apiFunc {
	return func(w http.ResponseWriter, r *http.Request) error {
		id, err := pathID(r)
		if err != nil {
			return err
		}

		var row T
		if err := m.db.First(&row, id).Error; err != nil {
			return err
		}

		return writeView(w, http.StatusOK, view, row)
	}
}

func crudList[T, V any](tx *gorm.DB, order string, view func([]T) ([]V, error), search ...string) apiFunc {
	conds := make([]string, len(search))
	for i, column := range search {
		conds[i] = column + ` LIKE ? ESCAPE '\'`
	}

	where := "(" + strings.Join(conds, " OR ") + ")"

	return func(w http.ResponseWriter, r *http.Request) error {
		limit, offset, err := pageParams(r)
		if err != nil {
			return err
		}

		q := tx.Model(new(T))

		if s := strings.TrimSpace(r.URL.Query().Get("q")); s != "" && len(search) > 0 {
			q = q.Where(where, slices.Repeat([]any{"%" + likeEscaper.Replace(s) + "%"}, len(search))...)
		}

		q = q.Session(&gorm.Session{})

		var total int64
		if err := q.Count(&total).Error; err != nil {
			return err
		}

		var rows []T
		if err := q.Order(order).Limit(limit).Offset(offset).Find(&rows).Error; err != nil {
			return err
		}

		views, err := view(rows)
		if err != nil {
			return err
		}

		w.Header().Set("X-Total-Count", strconv.FormatInt(total, 10))
		writeJSON(w, http.StatusOK, views)

		return nil
	}
}

func pageParams(r *http.Request) (limit, offset int, err error) {
	limit = defaultLimit
	query := r.URL.Query()

	if s := query.Get("limit"); s != "" {
		if limit, err = strconv.Atoi(s); err != nil || limit < 1 {
			return 0, 0, invalid("limit must be a positive integer")
		}

		limit = min(limit, maxLimit)
	}

	if s := query.Get("offset"); s != "" {
		if offset, err = strconv.Atoi(s); err != nil || offset < 0 {
			return 0, 0, invalid("offset must be a non-negative integer")
		}
	}

	return limit, offset, nil
}

func insert[T, I any](m *Manager, w http.ResponseWriter, r *http.Request, row T, apply func(*I, *gorm.DB, *T) error) (T, error) {
	var in I
	if err := decode(w, r, &in); err != nil {
		return row, err
	}

	err := m.db.Transaction(func(tx *gorm.DB) error {
		if err := apply(&in, tx, &row); err != nil {
			return err
		}

		return tx.Create(&row).Error
	})
	if err == nil {
		m.hub.Changed()
	}

	return row, err
}

func crudCreate[T, I, V any](m *Manager, seed T, apply func(*I, *gorm.DB, *T) error, view func([]T) ([]V, error)) apiFunc {
	return func(w http.ResponseWriter, r *http.Request) error {
		row, err := insert(m, w, r, seed, apply)
		if err != nil {
			return err
		}

		return writeView(w, http.StatusCreated, view, row)
	}
}

func crudPatch[T, I, V any](m *Manager, columns []string, apply func(*I, *gorm.DB, *T) error, view func([]T) ([]V, error)) apiFunc {
	return func(w http.ResponseWriter, r *http.Request) error {
		id, err := pathID(r)
		if err != nil {
			return err
		}

		var in I
		if err := decode(w, r, &in); err != nil {
			return err
		}

		var row T

		err = m.db.Transaction(func(tx *gorm.DB) error {
			if err := tx.First(&row, id).Error; err != nil {
				return err
			}

			if err := apply(&in, tx, &row); err != nil {
				return err
			}

			return tx.Model(&row).Select(columns).Updates(&row).Error
		})
		if err != nil {
			return err
		}

		m.hub.Changed()

		return writeView(w, http.StatusOK, view, row)
	}
}

func crudDelete[T any](m *Manager, cleanup func(tx *gorm.DB, id uint) error) apiFunc {
	return func(w http.ResponseWriter, r *http.Request) error {
		id, err := pathID(r)
		if err != nil {
			return err
		}

		err = m.db.Transaction(func(tx *gorm.DB) error {
			if err := ensureAffected(tx.Delete(new(T), id)); err != nil {
				return err
			}

			if cleanup == nil {
				return nil
			}

			return cleanup(tx, id)
		})
		if err != nil {
			return err
		}

		m.hub.Changed()
		w.WriteHeader(http.StatusNoContent)

		return nil
	}
}
