package worker

import (
	"crypto/rand"
	"strconv"

	"github.com/veynu/nodus"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/Sn0wo2/derpctl/internal/store"
	"github.com/Sn0wo2/derpctl/internal/wire"
)

const metaStreamID, metaNextSeq = "stream_id", "next_seq"

type Meta struct {
	Key   string `gorm:"primaryKey;size:32"`
	Value string
}

type Ledger struct {
	db       *gorm.DB
	streamID string
}

func OpenLedger(app *nodus.Context, path string) (*Ledger, error) {
	db, err := store.Open(app, "sqlite://"+path)
	if err != nil {
		return nil, err
	}

	if err = db.AutoMigrate(&wire.Record{}, &Meta{}); err != nil {
		return nil, err
	}

	var m Meta
	if err = db.Limit(1).Find(&m, "key = ?", metaStreamID).Error; err != nil {
		return nil, err
	}

	l := &Ledger{db: db, streamID: m.Value}
	if l.streamID == "" {
		l.streamID = rand.Text()
		if err = l.db.Clauses(clause.OnConflict{UpdateAll: true}).Create(&Meta{Key: metaStreamID, Value: l.streamID}).Error; err != nil {
			return nil, err
		}
	}

	return l, nil
}

func (l *Ledger) StreamID() string { return l.streamID }

func (l *Ledger) Append(recs []wire.Record) error {
	if len(recs) == 0 {
		return nil
	}

	return l.db.Transaction(func(tx *gorm.DB) error {
		var m Meta
		if err := tx.Limit(1).Find(&m, "key = ?", metaNextSeq).Error; err != nil {
			return err
		}

		next := int64(1)

		if m.Value != "" {
			var err error
			if next, err = strconv.ParseInt(m.Value, 10, 64); err != nil {
				return err
			}
		}

		for i := range recs {
			recs[i].Seq = next + int64(i)
		}

		if err := tx.CreateInBatches(recs, 200).Error; err != nil {
			return err
		}

		return tx.Clauses(clause.OnConflict{UpdateAll: true}).Create(&Meta{Key: metaNextSeq, Value: strconv.FormatInt(next+int64(len(recs)), 10)}).Error
	})
}
