package worker

import (
	"encoding/json"
	"net/http"
	"strconv"

	"github.com/Sn0wo2/caelum"

	"github.com/Sn0wo2/derpctl/internal/logx"
	"github.com/Sn0wo2/derpctl/internal/wire"
)

const maxRecords = 2000

func (w *Worker) apiHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+wire.PathWorkerInfo, w.handleInfo)
	mux.HandleFunc("PUT "+wire.PathWorkerPolicy, w.handlePolicy)
	mux.HandleFunc("GET "+wire.PathWorkerRecords, w.handleRecords)
	mux.HandleFunc("POST "+wire.PathWorkerAck, w.handleAck)

	return mux
}

func (w *Worker) snapshot() wire.WorkerInfo {
	w.mu.Lock()
	defer w.mu.Unlock()

	return w.info
}

func (w *Worker) handleInfo(rw http.ResponseWriter, _ *http.Request) {
	writeJSON(rw, http.StatusOK, w.snapshot())
}

func (w *Worker) handlePolicy(rw http.ResponseWriter, r *http.Request) {
	var p wire.Policy
	if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
		writeError(rw, http.StatusBadRequest, "invalid policy")

		return
	}

	if err := w.update(p); err != nil {
		writeError(rw, http.StatusInternalServerError, "persist policy failed: "+err.Error())

		return
	}

	rw.WriteHeader(http.StatusNoContent)
}

func (w *Worker) handleRecords(rw http.ResponseWriter, r *http.Request) {
	limit := maxRecords
	if n, err := strconv.Atoi(r.URL.Query().Get("limit")); err == nil && n > 0 {
		limit = min(n, maxRecords)
	}

	recs, err := w.ledger.Pending(limit)
	if err != nil {
		writeError(rw, http.StatusInternalServerError, "internal error")

		return
	}

	writeJSON(rw, http.StatusOK, wire.RecordsResponse{
		StreamID: w.ledger.StreamID(),
		Info:     w.snapshot(),
		Records:  recs,
		Conns:    w.liveConns(),
	})
}

func (w *Worker) handleAck(rw http.ResponseWriter, r *http.Request) {
	var req wire.AckRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(rw, http.StatusBadRequest, "invalid request")

		return
	}

	if err := w.ledger.Ack(req.Seq); err != nil {
		writeError(rw, http.StatusInternalServerError, "internal error")

		return
	}

	rw.WriteHeader(http.StatusNoContent)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	if err := json.NewEncoder(w).Encode(v); err != nil {
		logx.Error("write response", caelum.Err(err))
	}
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
