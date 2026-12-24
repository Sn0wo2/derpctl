package stats

import (
	"crypto/rand"
	"strconv"
	"time"

	"github.com/Sn0wo2/derpctl/internal/storage"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/veynu/nodus"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const metaStreamID, metaNextSeq = "stream_id", "next_seq"

type Meta struct {
	Key   string `gorm:"primaryKey;size:32"`
	Value string
}

type Record struct {
	Transport string `json:"transport,omitempty"`
	Seq       int64  `gorm:"primaryKey;autoIncrement:false"`
	Kind      string
	At        time.Time
	NodeKey   string
	Up        int64
	Down      int64
	ConnID    string
	Remote    string
	StartedAt *time.Time
	Reason    string
}

type Ledger struct {
	database *gorm.DB
	StreamID string
}

func OpenLedger(app *nodus.Context, path string) (*Ledger, error) {
	database, err := storage.Open(app, "sqlite://"+path)
	if err != nil {
		return nil, err
	}

	if err = database.AutoMigrate(&Record{}, &Meta{}); err != nil {
		return nil, err
	}

	var m Meta
	if err = database.Limit(1).Find(&m, "key = ?", metaStreamID).Error; err != nil {
		return nil, err
	}

	l := &Ledger{database: database, StreamID: m.Value}
	if l.StreamID == "" {
		l.StreamID = rand.Text()
		if err = l.database.Clauses(clause.OnConflict{UpdateAll: true}).Create(&Meta{Key: metaStreamID, Value: l.StreamID}).Error; err != nil {
			return nil, err
		}
	}

	return l, nil
}

func (l *Ledger) Append(recs []wire.Record) error {
	if len(recs) == 0 {
		return nil
	}

	return l.database.Transaction(func(tx *gorm.DB) error {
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

		rows := make([]Record, len(recs))
		for i := range recs {
			recs[i].Seq = next + int64(i)
			rows[i] = Record(recs[i])
		}

		if err := tx.CreateInBatches(rows, 200).Error; err != nil {
			return err
		}

		return tx.Clauses(clause.OnConflict{UpdateAll: true}).Create(&Meta{Key: metaNextSeq, Value: strconv.FormatInt(next+int64(len(recs)), 10)}).Error
	})
}

func (l *Ledger) Read(limit int) ([]wire.Record, error) {
	var rows []Record
	if err := l.database.Order("seq").Limit(limit).Find(&rows).Error; err != nil {
		return nil, err
	}

	out := make([]wire.Record, len(rows))
	for i := range rows {
		out[i] = wire.Record(rows[i])
	}

	return out, nil
}

func (l *Ledger) Ack(seq int64) error {
	return l.database.Where("seq <= ?", seq).Delete(&Record{}).Error
}
