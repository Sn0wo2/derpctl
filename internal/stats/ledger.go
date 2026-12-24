package stats

import (
	"crypto/rand"
	"strconv"
	"time"

	"github.com/Sn0wo2/derpctl/internal/common/db"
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

func (r Record) Wire() wire.Record {
	return wire.Record{
		Transport: r.Transport, Seq: r.Seq, Kind: r.Kind, At: r.At, NodeKey: r.NodeKey,
		Up: r.Up, Down: r.Down, ConnID: r.ConnID, Remote: r.Remote, StartedAt: r.StartedAt, Reason: r.Reason,
	}
}

func FromWire(r wire.Record) Record {
	return Record{
		Transport: r.Transport, Seq: r.Seq, Kind: r.Kind, At: r.At, NodeKey: r.NodeKey,
		Up: r.Up, Down: r.Down, ConnID: r.ConnID, Remote: r.Remote, StartedAt: r.StartedAt, Reason: r.Reason,
	}
}

type Ledger struct {
	database *gorm.DB
	streamID string
}

func OpenLedger(app *nodus.Context, path string) (*Ledger, error) {
	database, err := db.Open(app, "sqlite://"+path)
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

	l := &Ledger{database: database, streamID: m.Value}
	if l.streamID == "" {
		l.streamID = rand.Text()
		if err = l.database.Clauses(clause.OnConflict{UpdateAll: true}).Create(&Meta{Key: metaStreamID, Value: l.streamID}).Error; err != nil {
			return nil, err
		}
	}

	return l, nil
}

func (l *Ledger) StreamID() string { return l.streamID }

func (l *Ledger) DB() *gorm.DB { return l.database }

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
			rows[i] = FromWire(recs[i])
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
		out[i] = rows[i].Wire()
	}

	return out, nil
}

func (l *Ledger) Ack(seq int64) error {
	return l.database.Where("seq <= ?", seq).Delete(&Record{}).Error
}

func (l *Ledger) Pending() (int64, error) {
	var n int64

	if err := l.database.Model(&Record{}).Count(&n).Error; err != nil {
		return 0, err
	}

	return n, nil
}
