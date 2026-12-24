package dispatch

import (
	"maps"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Sn0wo2/caelum"
	"github.com/Sn0wo2/derpctl/internal/router"
	"github.com/Sn0wo2/derpctl/internal/stats"
	"github.com/Sn0wo2/derpctl/internal/transport"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/veynu/nodus"
)

type Dispatcher struct {
	app           *nodus.Context
	router        *router.Router
	ledger        *stats.Ledger
	flushMu       sync.Mutex
	pending       []wire.Record
	ledgerBlocked atomic.Bool
	mu            sync.Mutex
	conns         map[string]*transport.Session
}

func New(app *nodus.Context, ledger *stats.Ledger, r *router.Router) *Dispatcher {
	return &Dispatcher{app: app, ledger: ledger, router: r, conns: map[string]*transport.Session{}}
}

func (d *Dispatcher) Blocked() bool { return d.ledgerBlocked.Load() }

func (d *Dispatcher) Pending() int {
	d.flushMu.Lock()
	defer d.flushMu.Unlock()

	return len(d.pending)
}

func (d *Dispatcher) SnapshotConns() map[string]*transport.Session {
	d.mu.Lock()
	defer d.mu.Unlock()

	return maps.Clone(d.conns)
}

func (d *Dispatcher) Kick(c *transport.Session, reason string) {
	if c.Reason.CompareAndSwap(nil, &reason) {
		go c.Stop()
	}
}

func (d *Dispatcher) Admit(c *transport.Session, nodeKey string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()

	return d.router.Authorize(c, nodeKey, time.Now())
}

func (d *Dispatcher) UpdatePolicy(p wire.Policy) {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.router.Update(p, d.conns, d.Kick)
}

func (d *Dispatcher) Register(c *transport.Session) bool {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.ledgerBlocked.Load() || d.conns[c.ID] != nil || !d.app.Begin() {
		return false
	}

	d.conns[c.ID] = c

	return true
}

func (d *Dispatcher) LiveConns() []wire.Conn {
	d.mu.Lock()
	defer d.mu.Unlock()

	conns := make([]wire.Conn, 0, len(d.conns))
	for _, c := range d.conns {
		if c.Key != "" {
			conns = append(conns, wire.Conn{
				ID: c.ID, NodeKey: c.Key, Remote: c.Remote, Transport: c.Transport,
				StartedAt: c.Started, Up: c.Up.Load(), Down: c.Down.Load(),
			})
		}
	}

	return conns
}

func (d *Dispatcher) Sweep(now time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()

	for _, c := range d.conns {
		if d.router.Expired(c, now) {
			d.Kick(c, "expired")
		}
	}
}

func (d *Dispatcher) Flush() {
	d.flushMu.Lock()
	defer d.flushMu.Unlock()

	d.appendPendingLocked()

	if len(d.pending) != 0 {
		return
	}

	d.mu.Lock()

	at := time.Now().UTC()
	for _, c := range d.conns {
		if rec, ok := c.Take(at); ok {
			d.pending = append(d.pending, rec)
		}
	}
	d.mu.Unlock()

	d.appendPendingLocked()
}

func (d *Dispatcher) Finish(sessions ...*transport.Session) {
	d.flushMu.Lock()
	defer d.flushMu.Unlock()

	at := time.Now().UTC()

	d.mu.Lock()
	ended := false

	for _, c := range sessions {
		if d.conns[c.ID] != c {
			continue
		}

		ended = true

		delete(d.conns, c.ID)

		if c.Key == "" {
			continue
		}

		if rec, dirty := c.Take(at); dirty {
			d.pending = append(d.pending, rec)
		}

		reason := "closed"
		if r := c.Reason.Load(); r != nil {
			reason = *r
		}

		d.pending = append(d.pending, wire.Record{
			Kind: wire.KindSession, At: at, NodeKey: c.Key, Up: c.FlushedUp, Down: c.FlushedDown,
			Transport: c.Transport, ConnID: c.ID, Remote: c.Remote, StartedAt: &c.Started, Reason: reason,
		})
	}
	d.mu.Unlock()

	d.appendPendingLocked()

	if ended {
		d.app.End()
	}
}

func (d *Dispatcher) appendPendingLocked() {
	if len(d.pending) == 0 {
		return
	}

	if err := d.ledger.Append(d.pending); err != nil {
		d.ledgerBlocked.Store(true)
		_ = caelum.Error("ledger append failed", caelum.Int("pending", len(d.pending)), caelum.Err(err))

		return
	}

	d.pending = nil
	d.ledgerBlocked.Store(false)
}
