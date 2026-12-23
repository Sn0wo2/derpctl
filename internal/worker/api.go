package worker

import (
	"github.com/Sn0wo2/derpctl/internal/wire"
)

const maxRecords = 2000

func (w *Worker) Snapshot() wire.WorkerInfo {
	w.mu.Lock()
	defer w.mu.Unlock()

	return w.info
}
