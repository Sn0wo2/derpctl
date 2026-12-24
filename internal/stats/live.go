package stats

import (
	"cmp"
	"slices"
	"sync"
	"time"

	"github.com/Sn0wo2/derpctl/internal/storage"
	"github.com/Sn0wo2/derpctl/internal/wire"
)

type LiveSet struct {
	at    time.Time
	conns []wire.Conn
}

type LiveRegistry struct {
	mu   sync.Mutex
	live map[uint]LiveSet
}

func (r *LiveRegistry) Record(workerID uint, conns []wire.Conn) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.live == nil {
		r.live = make(map[uint]LiveSet)
	}

	r.live[workerID] = LiveSet{at: time.Now(), conns: conns}
}

func (r *LiveRegistry) Live() []wire.LiveConn {
	now := time.Now()
	live := []wire.LiveConn{}

	r.mu.Lock()
	for id, set := range r.live {
		if now.Sub(set.at) >= storage.WorkerOnlineWindow {
			delete(r.live, id)

			continue
		}

		for _, c := range set.conns {
			live = append(live, wire.LiveConn{WorkerID: id, Conn: c})
		}
	}
	r.mu.Unlock()

	slices.SortFunc(live, func(a, b wire.LiveConn) int {
		return cmp.Or(cmp.Compare(a.WorkerID, b.WorkerID), a.StartedAt.Compare(b.StartedAt), cmp.Compare(a.ID, b.ID))
	})

	return live
}
