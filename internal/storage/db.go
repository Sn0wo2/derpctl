package storage

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/samber/lo"
	"github.com/veynu/nodus"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type ConflictError string

func (e ConflictError) Error() string { return string(e) + " already exists" }

type InvalidError string

func (e InvalidError) Error() string { return string(e) }

func Open(app *nodus.Context, dsn string) (*gorm.DB, error) {
	path, ok := strings.CutPrefix(dsn, "sqlite://")
	if !ok || path == "" {
		return nil, errors.New("expected sqlite://path/to/file.db")
	}

	if !strings.Contains(path, "?") {
		path += "?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_txlock=immediate"
	}

	database, err := gorm.Open(sqlite.Open(path), &gorm.Config{Logger: logger.Discard, SkipDefaultTransaction: true, NowFunc: func() time.Time { return time.Now().UTC() }})
	if err != nil {
		return nil, err
	}

	pool, err := database.DB()
	if err != nil {
		return nil, err
	}

	if _, err := app.Register(pool); err != nil {
		return nil, errors.Join(err, pool.Close())
	}

	return database, nil
}

func FindIn[T any, K cmp.Ordered](database *gorm.DB, column string, keys []K, columns ...string) ([]T, error) {
	q := database.Session(&gorm.Session{})

	var out []T

	keys = slices.Clone(keys)
	slices.Sort(keys)

	for chunk := range slices.Chunk(slices.Compact(keys), 500) {
		query := q
		if len(columns) > 0 {
			query = query.Select(columns)
		}

		var rows []T
		if err := query.Where(column+" IN ?", chunk).Find(&rows).Error; err != nil {
			return nil, err
		}

		out = append(out, rows...)
	}

	return out, nil
}

func Free(database *gorm.DB, model any, id uint, column string, value any, what string) error {
	var n int64
	if err := database.Model(model).Where(column+" = ?", value).Where("id <> ?", id).Count(&n).Error; err != nil {
		return err
	}

	if n > 0 {
		return ConflictError(what)
	}

	return nil
}

func Require[T any](database *gorm.DB, id *uint, name string) error {
	if id == nil {
		return nil
	}

	err := database.Select("id").First(new(T), *id).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return InvalidError(fmt.Sprintf("%s %d does not exist", name, *id))
	}

	return err
}

func Counts(database *gorm.DB, column string, ids []uint) (map[uint]int64, error) {
	type count struct {
		ID uint
		N  int64
	}

	var rows []count
	if err := database.Where(column+" IN ?", ids).Group(column).Select(column + " AS id, COUNT(*) AS n").Scan(&rows).Error; err != nil {
		return nil, err
	}

	return lo.Associate(rows, func(row count) (uint, int64) { return row.ID, row.N }), nil
}
