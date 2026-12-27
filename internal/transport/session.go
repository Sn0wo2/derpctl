package transport

import (
	"sync/atomic"
	"time"

	"github.com/Sn0wo2/derpctl/internal/wire"
)

type Session struct {
	Verified    bool
	RelayUserID uint
	Stop        func()
	Expiry      atomic.Pointer[time.Time]

	ID        string
	Remote    string
	Transport string
	Started   time.Time

	Up, Down               atomic.Int64
	Limits                 atomic.Pointer[Limits]
	Reason                 atomic.Pointer[string]
	Key                    string
	FlushedUp, FlushedDown int64
}

func (c *Session) Take(at time.Time) (wire.Record, bool) {
	if c.Key == "" {
		return wire.Record{}, false
	}

	up, down := c.Up.Load(), c.Down.Load()

	rec := wire.Record{
		Kind:      wire.KindTraffic,
		At:        at,
		NodeKey:   c.Key,
		Up:        up - c.FlushedUp,
		Down:      down - c.FlushedDown,
		Transport: c.Transport,
		ConnID:    c.ID,
	}
	c.FlushedUp, c.FlushedDown = up, down

	return rec, rec.Up != 0 || rec.Down != 0
}

func (c *Session) Kick(reason string) {
	if c.Reason.CompareAndSwap(nil, &reason) {
		go c.Stop()
	}
}
