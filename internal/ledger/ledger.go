package ledger

import (
	"crypto/rand"
	"strconv"

	"github.com/veynu/nodus"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/Sn0wo2/derpctl/internal/store"
	"github.com/Sn0wo2/derpctl/internal/wire"
)

const (
	metaStreamID = "stream_id"
	metaNextSeq  = "next_seq"
)

type meta struct {
	Key   string `gorm:"primaryKey;size:32"`
	Value string
}

type Ledger struct {
	db       *gorm.DB
	streamID string
}

func Open(app *nodus.Context, path string) (*Ledger, error) {
	db, err := store.Open(app, "sqlite://"+path)
	if err != nil {
		return nil, err
	}

	if err = db.AutoMigrate(&wire.Record{}, &meta{}); err != nil {
		return nil, err
	}

	streamID, err := getMeta(db, metaStreamID)
	if err != nil {
		return nil, err
	}

	if streamID == "" {
		streamID = rand.Text()
		if err = setMeta(db, metaStreamID, streamID); err != nil {
			return nil, err
		}
	}

	return &Ledger{db: db, streamID: streamID}, nil
}

func (l *Ledger) StreamID() string { return l.streamID }

func (l *Ledger) Append(recs []wire.Record) error {
	if len(recs) == 0 {
		return nil
	}

	return l.db.Transaction(func(tx *gorm.DB) error {
		v, err := getMeta(tx, metaNextSeq)
		if err != nil {
			return err
		}

		next := int64(1)
		if v != "" {
			if next, err = strconv.ParseInt(v, 10, 64); err != nil {
				return err
			}
		}

		for i := range recs {
			recs[i].Seq = next + int64(i)
		}

		if err := tx.CreateInBatches(recs, 200).Error; err != nil {
			return err
		}

		return setMeta(tx, metaNextSeq, strconv.FormatInt(next+int64(len(recs)), 10))
	})
}

func (l *Ledger) Pending(limit int) (recs []wire.Record, err error) {
	err = l.db.Order("seq").Limit(limit).Find(&recs).Error

	return recs, err
}

func (l *Ledger) Ack(seq int64) error {
	return l.db.Where("seq <= ?", seq).Delete(&wire.Record{}).Error
}

func (l *Ledger) PendingCount() (n int64, err error) {
	err = l.db.Model(&wire.Record{}).Count(&n).Error

	return n, err
}

func getMeta(db *gorm.DB, key string) (string, error) {
	var m meta

	err := db.Limit(1).Find(&m, "key = ?", key).Error

	return m.Value, err
}

func setMeta(db *gorm.DB, key, value string) error {
	return db.Clauses(clause.OnConflict{UpdateAll: true}).Create(&meta{Key: key, Value: value}).Error
}
