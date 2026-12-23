package hub

import (
	"cmp"
	"slices"
	"time"

	"github.com/Sn0wo2/derpctl/internal/store"
	"github.com/Sn0wo2/derpctl/internal/wire"
)

type LiveSet struct {
	at    time.Time
	conns []wire.Conn
}

func (h *Hub) LiveByWorker() map[uint][]wire.Conn {
	now := time.Now()

	h.liveMu.Lock()
	defer h.liveMu.Unlock()

	fresh := make(map[uint][]wire.Conn, len(h.live))
	for id, set := range h.live {
		if now.Sub(set.at) >= store.WorkerOnlineWindow {
			delete(h.live, id)

			continue
		}

		fresh[id] = set.conns
	}

	return fresh
}

func (h *Hub) Live() []wire.LiveConn {
	live := []wire.LiveConn{}

	for id, conns := range h.LiveByWorker() {
		for _, c := range conns {
			live = append(live, wire.LiveConn{WorkerID: id, Conn: c})
		}
	}

	slices.SortFunc(live, func(a, b wire.LiveConn) int {
		return cmp.Or(cmp.Compare(a.WorkerID, b.WorkerID), a.StartedAt.Compare(b.StartedAt), cmp.Compare(a.ID, b.ID))
	})

	return live
}
