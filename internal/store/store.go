package store

import (
	"errors"
	"strings"
	"time"

	"github.com/Sn0wo2/agnosco"
	"github.com/glebarez/sqlite"
	"github.com/veynu/nodus"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/logger"
)

var drivers = agnosco.NewRegistry[gorm.Dialector]()

func init() {
	drivers.Register(agnosco.Driver[gorm.Dialector]{
		Name:    "sqlite",
		Schemes: []string{"sqlite", "sqlite3"},
		Open: func(dsn string) gorm.Dialector {
			_, path, _ := strings.Cut(dsn, "://")
			if !strings.Contains(path, "?") {
				path += "?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_txlock=immediate"
			}

			return sqlite.Open(path)
		},
	})
}

func Open(app *nodus.Context, dsn string) (*gorm.DB, error) {
	dialector, err := drivers.Open(dsn)
	if err != nil {
		return nil, err
	}

	db, err := gorm.Open(dialector, &gorm.Config{
		Logger:                 logger.Discard,
		SkipDefaultTransaction: true,
		NowFunc:                func() time.Time { return time.Now().UTC() },
	})
	if err != nil {
		return nil, err
	}

	pool, err := db.DB()
	if err != nil {
		return nil, err
	}

	if _, err := app.Register(pool); err != nil {
		return nil, errors.Join(err, pool.Close())
	}

	return db, nil
}

func Migrate(db *gorm.DB) error {
	if db.Migrator().HasColumn(&Worker{}, "token_hash") {
		if err := db.Migrator().DropColumn(&Worker{}, "token_hash"); err != nil {
			return err
		}
	}

	return db.AutoMigrate(
		&Setting{}, &User{}, &Device{}, &Worker{}, &Group{}, &GroupWorker{}, &SyncSource{},
		&TrafficHourly{}, &TrafficDaily{}, &Session{}, &IngestCursor{},
	)
}

type Setting struct {
	Name  string `gorm:"primaryKey;size:64"`
	Value string
}

func GetSetting(db *gorm.DB, name string) (string, error) {
	var s Setting

	err := db.Limit(1).Find(&s, "name = ?", name).Error

	return s.Value, err
}

func SetSetting(db *gorm.DB, name, value string) error {
	return db.Clauses(clause.OnConflict{UpdateAll: true}).Create(&Setting{Name: name, Value: value}).Error
}
