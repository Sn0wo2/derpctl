package utils

import (
	"cmp"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/labstack/echo/v5"
	"gorm.io/gorm"
)

var likeEscaper = strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)

const usageBatch = 50

type CRUD struct{ Changed func() }

type Map struct{}

func (Map) GetOrNew[K comparable, V any](m map[K]*V, key K) *V {
	v, ok := m[key]
	if !ok {
		v = new(V)
		m[key] = v
	}

	return v
}

func (CRUD) ID(c *echo.Context) (uint, error) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 32)
	if err != nil || id == 0 {
		return 0, HTTP{}.NotFound()
	}

	return uint(id), nil
}

func (CRUD) QueryID(c *echo.Context, name string) (*uint, error) {
	s := c.QueryParam(name)
	if s == "" {
		return nil, nil //nolint:nilnil
	}

	v, err := strconv.ParseUint(s, 10, 32)
	if err != nil {
		return nil, HTTP{}.Invalid("%s must be a non-negative integer", name)
	}

	id := uint(v)

	return &id, nil
}

func (CRUD) Free(tx *gorm.DB, model any, id uint, column string, value any, what string) error {
	var n int64
	if err := tx.Model(model).Where(column+" = ?", value).Where("id <> ?", id).Count(&n).Error; err != nil {
		return err
	}

	if n > 0 {
		return HTTP{}.Conflict("%s already exists", what)
	}

	return nil
}

func (CRUD) ApplyDeltas(tx *gorm.DB, table, ddl string, width int, rows [][]any, update string) error {
	if len(rows) == 0 {
		return nil
	}

	if err := tx.Exec("CREATE TEMP TABLE IF NOT EXISTS " + table + " (" + ddl + ")").Error; err != nil {
		return err
	}

	if err := tx.Exec("DELETE FROM " + table).Error; err != nil {
		return err
	}

	pattern := "(" + strings.Repeat("?,", width-1) + "?),"
	for chunk := range slices.Chunk(rows, usageBatch) {
		sql := "INSERT INTO " + table + " VALUES " + strings.TrimSuffix(strings.Repeat(pattern, len(chunk)), ",")
		if err := tx.Exec(sql, slices.Concat(chunk...)...).Error; err != nil {
			return err
		}
	}

	return tx.Exec(update).Error
}

func (CRUD) FindIn[T any, K cmp.Ordered](db *gorm.DB, column string, keys []K, columns ...string) ([]T, error) {
	db = db.Session(&gorm.Session{})

	var out []T

	for chunk := range slices.Chunk(slices.Compact(slices.Sorted(slices.Values(keys))), 500) {
		q := db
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

func (CRUD) Project[T, V any](in []T) ([]V, error) {
	if in == nil {
		return []V{}, nil
	}

	data, err := json.Marshal(in)
	if err != nil {
		return nil, err
	}

	var out []V

	err = json.Unmarshal(data, &out)

	return out, err
}

func (CRUD) Require[T any](tx *gorm.DB, id *uint, name string) error {
	if id == nil {
		return nil
	}

	err := tx.Select("id").First(new(T), *id).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return HTTP{}.Invalid("%s %d does not exist", name, *id)
	}

	return err
}

func (CRUD) Counts(tx *gorm.DB, column string, ids []uint) (map[uint]int64, error) {
	var rows []struct {
		ID uint
		N  int64
	}
	if err := tx.Where(column+" IN ?", ids).Group(column).Select(column + " AS id, COUNT(*) AS n").Scan(&rows).Error; err != nil {
		return nil, err
	}

	out := make(map[uint]int64, len(rows))
	for _, row := range rows {
		out[row.ID] = row.N
	}

	return out, nil
}

func (CRUD) List[T, V any](c *echo.Context, db *gorm.DB, view func([]T) ([]V, error), order string, scope func(*gorm.DB) *gorm.DB, search ...string) error {
	limit, offset, err := HTTP{}.Page(c)
	if err != nil {
		return err
	}

	q := db.Model(new(T))
	if scope != nil {
		q = scope(q)
	}

	if s := strings.TrimSpace(c.QueryParam("q")); s != "" && len(search) > 0 {
		conds := make([]string, len(search))
		for i, column := range search {
			conds[i] = column + ` LIKE ? ESCAPE '\'`
		}

		q = q.Where("("+strings.Join(conds, " OR ")+")", slices.Repeat([]any{"%" + likeEscaper.Replace(s) + "%"}, len(search))...)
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

	c.Response().Header().Set("X-Total-Count", strconv.FormatInt(total, 10))

	return c.JSON(http.StatusOK, views)
}

func (CRUD) Get[T, V any](c *echo.Context, db *gorm.DB, view func([]T) ([]V, error)) error {
	id, err := (CRUD{}).ID(c)
	if err != nil {
		return err
	}

	var row T
	if err := db.First(&row, id).Error; err != nil {
		return err
	}

	views, err := view([]T{row})
	if err != nil {
		return err
	}

	return c.JSON(http.StatusOK, views[0])
}

func (cr CRUD) Create[T, I, V any](c *echo.Context, db *gorm.DB, seed T, apply func(*I, *gorm.DB, *T) error, view func([]T) ([]V, error)) error {
	var in I
	if err := (HTTP{}).Bind(c, &in); err != nil {
		return err
	}

	err := db.Transaction(func(tx *gorm.DB) error {
		if err := apply(&in, tx, &seed); err != nil {
			return err
		}

		return tx.Create(&seed).Error
	})
	if err != nil {
		return err
	}

	cr.Changed()

	views, err := view([]T{seed})
	if err != nil {
		return err
	}

	return c.JSON(http.StatusCreated, views[0])
}

func (cr CRUD) Patch[T, I, V any](c *echo.Context, db *gorm.DB, columns []string, apply func(*I, *gorm.DB, *T) error, view func([]T) ([]V, error)) error {
	id, err := (CRUD{}).ID(c)
	if err != nil {
		return err
	}

	var in I
	if err := (HTTP{}).Bind(c, &in); err != nil {
		return err
	}

	var row T

	err = db.Transaction(func(tx *gorm.DB) error {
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

	cr.Changed()

	views, err := view([]T{row})
	if err != nil {
		return err
	}

	return c.JSON(http.StatusOK, views[0])
}

func (cr CRUD) Delete[T any](c *echo.Context, db *gorm.DB, cleanup func(*gorm.DB, uint) error) error {
	id, err := (CRUD{}).ID(c)
	if err != nil {
		return err
	}

	err = db.Transaction(func(tx *gorm.DB) error {
		res := tx.Delete(new(T), id)
		switch {
		case res.Error != nil:
			return res.Error
		case res.RowsAffected == 0:
			return HTTP{}.NotFound()
		case cleanup != nil:
			return cleanup(tx, id)
		}

		return nil
	})
	if err != nil {
		return err
	}

	cr.Changed()

	return c.NoContent(http.StatusNoContent)
}
