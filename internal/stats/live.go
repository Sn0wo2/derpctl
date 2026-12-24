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

func NewLiveRegistry() *LiveRegistry { return &LiveRegistry{live: map[uint]LiveSet{}} }

func (r *LiveRegistry) Record(workerID uint, conns []wire.Conn) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.live[workerID] = LiveSet{at: time.Now(), conns: conns}
}

func (r *LiveRegistry) ByWorker() map[uint][]wire.Conn {
	now := time.Now()

	r.mu.Lock()
	defer r.mu.Unlock()

	fresh := make(map[uint][]wire.Conn, len(r.live))
	for id, set := range r.live {
		if now.Sub(set.at) >= storage.WorkerOnlineWindow {
			delete(r.live, id)

			continue
		}

		fresh[id] = set.conns
	}

	return fresh
}

func (r *LiveRegistry) All() []wire.LiveConn {
	live := []wire.LiveConn{}

	for id, conns := range r.ByWorker() {
		for _, c := range conns {
			live = append(live, wire.LiveConn{WorkerID: id, Conn: c})
		}
	}

	slices.SortFunc(live, func(a, b wire.LiveConn) int {
		return cmp.Or(cmp.Compare(a.WorkerID, b.WorkerID), a.StartedAt.Compare(b.StartedAt), cmp.Compare(a.ID, b.ID))
	})

	return live
}
