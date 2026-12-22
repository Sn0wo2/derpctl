package worker

import (
	"time"

	"github.com/Sn0wo2/caelum"

	"github.com/Sn0wo2/derpctl/internal/logx"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/Sn0wo2/derpctl/internal/worker/traffic"
)

func (w *Worker) kick(c *traffic.Session, reason string) {
	if c.Reason.CompareAndSwap(nil, &reason) {
		w.metrics.kicks.WithLabelValues(reason).Inc()

		go c.Stop()
	}
}

func (w *Worker) register(c *traffic.Session) bool {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.ledgerBlocked.Load() || !w.app.Begin() {
		return false
	}

	w.conns[c.ID] = c

	return true
}

func (w *Worker) closeConns() {
	w.mu.Lock()
	defer w.mu.Unlock()

	for _, c := range w.conns {
		w.kick(c, "shutdown")
	}
}

func (w *Worker) liveConns() []wire.Conn {
	w.mu.Lock()
	defer w.mu.Unlock()

	conns := make([]wire.Conn, 0, len(w.conns))

	for _, c := range w.conns {
		if c.Key != "" {
			conns = append(conns, wire.Conn{
				ID:        c.ID,
				NodeKey:   c.Key,
				Remote:    c.Remote,
				Transport: c.Transport,
				StartedAt: c.Started,
				Up:        c.Up.Load(),
				Down:      c.Down.Load(),
			})
		}
	}

	return conns
}

func (w *Worker) traffic() (up, down int64) {
	w.mu.Lock()
	defer w.mu.Unlock()

	up, down = w.finishedUp, w.finishedDown

	for _, c := range w.conns {
		if c.Key != "" && c.Transport != wire.TransportRelay {
			up += c.Up.Load()
			down += c.Down.Load()
		}
	}

	return up, down
}

func (w *Worker) appendPending() {
	if len(w.pending) == 0 {
		return
	}

	if err := w.ledger.Append(w.pending); err != nil {
		w.ledgerBlocked.Store(true)
		logx.Error("ledger append failed", caelum.Int("pending", len(w.pending)), caelum.Err(err))

		return
	}

	w.pending = nil
	w.ledgerBlocked.Store(false)
}

func (w *Worker) flush() {
	w.flushMu.Lock()
	defer w.flushMu.Unlock()

	w.appendPending()

	var (
		recs   []wire.Record
		owners []*traffic.Session
	)

	w.mu.Lock()

	at := time.Now().UTC()

	for _, c := range w.conns {
		if rec, ok := c.Take(at); ok {
			recs = append(recs, rec)
			owners = append(owners, c)
		}
	}

	w.mu.Unlock()

	err := w.ledger.Append(recs)
	if err == nil {
		return
	}

	logx.Error("ledger append failed", caelum.Err(err))

	w.mu.Lock()
	defer w.mu.Unlock()

	for i, c := range owners {
		c.FlushedUp -= recs[i].Up
		c.FlushedDown -= recs[i].Down
	}
}

func (w *Worker) finish(sessions ...*traffic.Session) {
	defer w.app.End()

	w.flushMu.Lock()
	defer w.flushMu.Unlock()

	at := time.Now().UTC()

	w.mu.Lock()
	for _, c := range sessions {
		delete(w.conns, c.ID)

		if c.Key == "" {
			continue
		}

		if rec, dirty := c.Take(at); dirty {
			w.pending = append(w.pending, rec)
		}

		if c.Transport != wire.TransportRelay {
			w.finishedUp += c.FlushedUp
			w.finishedDown += c.FlushedDown
			w.metrics.connections.Dec()
		}

		w.pending = append(w.pending, wire.Record{
			Kind:      wire.KindSession,
			At:        at,
			NodeKey:   c.Key,
			Up:        c.FlushedUp,
			Down:      c.FlushedDown,
			Transport: c.Transport,
			ConnID:    c.ID,
			Remote:    c.Remote,
			StartedAt: &c.Started,
			Reason:    *c.Reason.Load(),
		})
	}
	w.mu.Unlock()
	w.appendPending()
}
