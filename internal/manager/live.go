package manager

import (
	"cmp"
	"net/http"
	"slices"
	"strconv"

	"github.com/Sn0wo2/derpctl/internal/store"
	"github.com/Sn0wo2/derpctl/internal/wire"
)

type connView struct {
	wire.LiveConn
	WorkerName string `json:"worker_name"`
	DeviceID   uint   `json:"device_id"`
	DeviceName string `json:"device_name"`
	UserID     uint   `json:"user_id"`
	UserName   string `json:"user_name"`
}

type sessionView struct {
	store.Session
	WorkerName string `json:"worker_name"`
	DeviceName string `json:"device_name"`
	UserName   string `json:"user_name"`
}

func (m *Manager) deviceRefs(conns []wire.LiveConn) (map[string]store.Device, error) {
	keys := pluck(conns, func(c wire.LiveConn) string { return c.NodeKey })

	devices, err := findIn[store.Device](m.db, "node_key", keys, "id", "user_id", "name", "node_key")
	if err != nil {
		return nil, err
	}

	refs := make(map[string]store.Device, len(devices))
	for _, d := range devices {
		refs[d.NodeKey] = d
	}

	return refs, nil
}

func (m *Manager) connViews(conns []wire.LiveConn) ([]connView, error) {
	refs, err := m.deviceRefs(conns)
	if err != nil {
		return nil, err
	}

	var userIDs []uint

	for _, d := range refs {
		if d.UserID != nil {
			userIDs = append(userIDs, *d.UserID)
		}
	}

	workerNames, err := m.names("workers", pluck(conns, func(c wire.LiveConn) uint { return c.WorkerID }))
	if err != nil {
		return nil, err
	}

	userNames, err := m.names("users", userIDs)
	if err != nil {
		return nil, err
	}

	views := make([]connView, len(conns))

	for i, c := range conns {
		views[i] = connView{LiveConn: c, WorkerName: workerNames[c.WorkerID]}

		if d, ok := refs[c.NodeKey]; ok {
			views[i].DeviceID, views[i].DeviceName = d.ID, d.Name

			if d.UserID != nil {
				views[i].UserID, views[i].UserName = *d.UserID, userNames[*d.UserID]
			}
		}
	}

	slices.SortFunc(views, func(a, b connView) int {
		return cmp.Or(b.StartedAt.Compare(a.StartedAt), cmp.Compare(a.ID, b.ID))
	})

	return views, nil
}

func (m *Manager) listConnections(w http.ResponseWriter, r *http.Request) error {
	workerID, err := uintParam(r, "worker_id")
	if err != nil {
		return err
	}

	userID, err := uintParam(r, "user_id")
	if err != nil {
		return err
	}

	deviceID, err := uintParam(r, "device_id")
	if err != nil {
		return err
	}

	conns := m.hub.Live()
	if workerID != nil {
		conns = slices.DeleteFunc(slices.Clone(conns), func(c wire.LiveConn) bool { return c.WorkerID != *workerID })
	}

	views, err := m.connViews(conns)
	if err != nil {
		return err
	}

	views = slices.DeleteFunc(views, func(v connView) bool {
		return (userID != nil && v.UserID != *userID) || (deviceID != nil && v.DeviceID != *deviceID)
	})

	w.Header().Set("X-Total-Count", strconv.Itoa(len(views)))
	writeJSON(w, http.StatusOK, views)

	return nil
}

func (m *Manager) sessionViews(sessions []store.Session) ([]sessionView, error) {
	workerNames, err := m.names("workers", pluck(sessions, func(s store.Session) uint { return s.WorkerID }))
	if err != nil {
		return nil, err
	}

	deviceNames, err := m.names("devices", pluck(sessions, func(s store.Session) uint { return s.DeviceID }))
	if err != nil {
		return nil, err
	}

	userNames, err := m.names("users", pluck(sessions, func(s store.Session) uint { return s.UserID }))
	if err != nil {
		return nil, err
	}

	views := make([]sessionView, len(sessions))
	for i, s := range sessions {
		views[i] = sessionView{Session: s, WorkerName: workerNames[s.WorkerID], DeviceName: deviceNames[s.DeviceID], UserName: userNames[s.UserID]}
	}

	return views, nil
}

func (m *Manager) listSessions(w http.ResponseWriter, r *http.Request) error {
	tx := m.db

	for _, filter := range []string{"worker_id", "user_id", "device_id"} {
		id, err := uintParam(r, filter)
		if err != nil {
			return err
		}

		if id != nil {
			tx = tx.Where(filter+" = ?", *id)
		}
	}

	return crudList(tx, "ended_at DESC, id DESC", m.sessionViews)(w, r)
}
