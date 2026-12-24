package db

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/Sn0wo2/agnosco"
	"github.com/glebarez/sqlite"
	"github.com/veynu/nodus"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type ConflictError string

func (e ConflictError) Error() string { return string(e) + " already exists" }

type InvalidError string

func (e InvalidError) Error() string { return string(e) }

var drivers = agnosco.NewRegistry[gorm.Dialector]()

func init() {
	drivers.Register(agnosco.Driver[gorm.Dialector]{Name: "sqlite", Schemes: []string{"sqlite", "sqlite3"}, Open: func(dsn string) gorm.Dialector {
		_, path, _ := strings.Cut(dsn, "://")
		if !strings.Contains(path, "?") {
			path += "?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_txlock=immediate"
		}

		return sqlite.Open(path)
	}})
}

func Open(app *nodus.Context, dsn string) (*gorm.DB, error) {
	dialector, err := drivers.Open(dsn)
	if err != nil {
		return nil, err
	}

	database, err := gorm.Open(dialector, &gorm.Config{Logger: logger.Discard, SkipDefaultTransaction: true, NowFunc: func() time.Time { return time.Now().UTC() }})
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

type Page struct {
	Limit, Offset int
	Search        string
	SearchColumns []string
	Order         string
	Scope         func(*gorm.DB) *gorm.DB
}

var likeEscaper = strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)

const usageBatch = 50

func List[T, V any](database *gorm.DB, p Page, view func([]T) ([]V, error)) ([]V, int64, error) {
	q := database.Model(new(T))
	if p.Scope != nil {
		q = p.Scope(q)
	}

	if s := strings.TrimSpace(p.Search); s != "" && len(p.SearchColumns) > 0 {
		conds := make([]string, len(p.SearchColumns))
		for i, column := range p.SearchColumns {
			conds[i] = column + ` LIKE ? ESCAPE '\'`
		}

		q = q.Where("("+strings.Join(conds, " OR ")+")", slices.Repeat([]any{"%" + likeEscaper.Replace(s) + "%"}, len(p.SearchColumns))...)
	}

	q = q.Session(&gorm.Session{})

	var total int64
	if err := q.Count(&total).Error; err != nil {
		return nil, 0, err
	}

	var rows []T
	if err := q.Order(p.Order).Limit(p.Limit).Offset(p.Offset).Find(&rows).Error; err != nil {
		return nil, 0, err
	}

	views, err := view(rows)
	if err != nil {
		return nil, 0, err
	}

	return views, total, nil
}

func FindIn[T any, K cmp.Ordered](database *gorm.DB, column string, keys []K, columns ...string) ([]T, error) {
	q := database.Session(&gorm.Session{})

	var out []T

	for chunk := range slices.Chunk(slices.Compact(slices.Sorted(slices.Values(keys))), 500) {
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

func Project[T, V any](in []T) ([]V, error) {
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
	var rows []struct {
		ID uint
		N  int64
	}
	if err := database.Where(column+" IN ?", ids).Group(column).Select(column + " AS id, COUNT(*) AS n").Scan(&rows).Error; err != nil {
		return nil, err
	}

	out := make(map[uint]int64, len(rows))
	for _, row := range rows {
		out[row.ID] = row.N
	}

	return out, nil
}

func ApplyDeltas(database *gorm.DB, table, ddl string, width int, rows [][]any, update string) error {
	if len(rows) == 0 {
		return nil
	}

	if err := database.Exec("CREATE TEMP TABLE IF NOT EXISTS " + table + " (" + ddl + ")").Error; err != nil {
		return err
	}

	if err := database.Exec("DELETE FROM " + table).Error; err != nil {
		return err
	}

	pattern := "(" + strings.Repeat("?,", width-1) + "?),"
	for chunk := range slices.Chunk(rows, usageBatch) {
		sql := "INSERT INTO " + table + " VALUES " + strings.TrimSuffix(strings.Repeat(pattern, len(chunk)), ",")
		if err := database.Exec(sql, slices.Concat(chunk...)...).Error; err != nil {
			return err
		}
	}

	return database.Exec(update).Error
}
