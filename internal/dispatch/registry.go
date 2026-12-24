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
	metrics       *stats.WorkerMetrics
	router        *router.Router
	ledger        *stats.Ledger
	flushMu       sync.Mutex
	pending       []wire.Record
	ledgerBlocked atomic.Bool
	mu            sync.Mutex
	conns         map[string]*transport.Session
	finishedUp    int64
	finishedDown  int64
}

func New(app *nodus.Context, ledger *stats.Ledger, m *stats.WorkerMetrics, r *router.Router) *Dispatcher {
	return &Dispatcher{app: app, ledger: ledger, metrics: m, router: r, conns: map[string]*transport.Session{}}
}

func (d *Dispatcher) Blocked() bool { return d.ledgerBlocked.Load() }

func (d *Dispatcher) Pending() int { return len(d.pending) }

func (d *Dispatcher) SnapshotConns() map[string]*transport.Session {
	d.mu.Lock()
	defer d.mu.Unlock()

	return maps.Clone(d.conns)
}

func (d *Dispatcher) Kick(c *transport.Session, reason string) {
	if c.Reason.CompareAndSwap(nil, &reason) {
		d.metrics.Kicked(reason)

		go c.Stop()
	}
}

func (d *Dispatcher) Admit(c *transport.Session, nodeKey string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()

	if !d.router.Authorize(c, nodeKey, time.Now()) {
		d.metrics.Denied()

		return false
	}

	d.metrics.Admitted()

	return true
}

func (d *Dispatcher) Register(c *transport.Session) bool {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.ledgerBlocked.Load() || !d.app.Begin() {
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

func (d *Dispatcher) Traffic() (up, down int64) {
	d.mu.Lock()
	defer d.mu.Unlock()

	up, down = d.finishedUp, d.finishedDown
	for _, c := range d.conns {
		if c.Key != "" && c.Transport != wire.TransportRelay {
			up += c.Up.Load()
			down += c.Down.Load()
		}
	}

	return up, down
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

func (d *Dispatcher) AppendPending() {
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

func (d *Dispatcher) Flush() {
	d.flushMu.Lock()
	defer d.flushMu.Unlock()

	d.AppendPending()

	var (
		recs   []wire.Record
		owners []*transport.Session
	)

	d.mu.Lock()

	at := time.Now().UTC()
	for _, c := range d.conns {
		if rec, ok := c.Take(at); ok {
			recs = append(recs, rec)
			owners = append(owners, c)
		}
	}
	d.mu.Unlock()

	if err := d.ledger.Append(recs); err != nil {
		_ = caelum.Error("ledger append failed", caelum.Err(err))

		d.mu.Lock()
		defer d.mu.Unlock()

		for i, c := range owners {
			c.FlushedUp -= recs[i].Up
			c.FlushedDown -= recs[i].Down
		}
	}
}

func (d *Dispatcher) Finish(sessions ...*transport.Session) {
	defer d.app.End()

	d.flushMu.Lock()
	defer d.flushMu.Unlock()

	at := time.Now().UTC()

	d.mu.Lock()
	for _, c := range sessions {
		delete(d.conns, c.ID)

		if c.Key == "" {
			continue
		}

		if rec, dirty := c.Take(at); dirty {
			d.pending = append(d.pending, rec)
		}

		if c.Transport != wire.TransportRelay {
			d.finishedUp += c.FlushedUp
			d.finishedDown += c.FlushedDown
			d.metrics.ConnClosed()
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
	d.AppendPending()
}
