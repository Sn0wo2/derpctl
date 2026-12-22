package manager

import (
	"net/http"

	"github.com/Sn0wo2/derpctl/internal/store"
)

func (m *Manager) apiHandler() http.Handler {
	rt := router{http.NewServeMux()}

	rt.handle("GET /api/v1/overview", m.overview)

	rt.handle("GET /api/v1/workers", crudList(m.db, "id", m.workerViews, "name", "host_name", "region_code", "region_name"))
	rt.handle("POST /api/v1/workers", m.createWorker)
	rt.handle("GET /api/v1/workers/{id}", crudGet(m, m.workerViews))
	rt.handle("PATCH /api/v1/workers/{id}", crudPatch(m, workerColumns, (*workerInput).apply, m.workerViews))
	rt.handle("DELETE /api/v1/workers/{id}", crudDelete[store.Worker](m, deleteCursors))

	getUser := crudGet(m, m.userViews)

	rt.handle("GET /api/v1/groups", crudList(m.db, "id", m.groupViews, "name", "note"))
	rt.handle("POST /api/v1/groups", crudCreate(m, store.Group{}, (*groupInput).apply, m.groupViews))
	rt.handle("GET /api/v1/groups/{id}", crudGet(m, m.groupViews))
	rt.handle("PATCH /api/v1/groups/{id}", crudPatch(m, groupEditColumns, (*groupInput).apply, m.groupViews))
	rt.handle("DELETE /api/v1/groups/{id}", crudDelete[store.Group](m, detachGroup))
	rt.handle("PUT /api/v1/groups/{id}/workers", m.setGroupWorkers)

	rt.handle("GET /api/v1/users", crudList(m.db, "id", m.userViews, "name", "note"))
	rt.handle("POST /api/v1/users", crudCreate(m, store.User{Source: store.SourceManual}, (*userInput).apply, m.userViews))
	rt.handle("GET /api/v1/users/{id}", getUser)
	rt.handle("PATCH /api/v1/users/{id}", crudPatch(m, userColumns, (*userInput).apply, m.userViews))
	rt.handle("DELETE /api/v1/users/{id}", crudDelete[store.User](m, detachDevices))
	rt.handle("GET /api/v1/users/{id}/devices", m.listUserDevices)
	accountActions[store.User](m, rt, "/api/v1/users", getUser)

	getDevice := crudGet(m, m.deviceViews)

	rt.handle("GET /api/v1/devices", m.listDevices(m.db))
	rt.handle("POST /api/v1/devices", crudCreate(m, store.Device{Source: store.SourceManual, Active: true}, (*deviceInput).apply, m.deviceViews))
	rt.handle("POST /api/v1/devices/bulk", m.bulkDevices)
	rt.handle("GET /api/v1/devices/{id}", getDevice)
	rt.handle("PATCH /api/v1/devices/{id}", crudPatch(m, deviceColumns, (*deviceInput).apply, m.deviceViews))
	rt.handle("DELETE /api/v1/devices/{id}", crudDelete[store.Device](m, nil))
	accountActions[store.Device](m, rt, "/api/v1/devices", getDevice)

	rt.handle("GET /api/v1/sources", crudList(m.db, "id", sourceViews, "name", "base_url"))
	rt.handle("POST /api/v1/sources", crudCreate(m, store.SyncSource{Enabled: true}, (*sourceInput).apply, sourceViews))
	rt.handle("GET /api/v1/sources/{id}", crudGet(m, sourceViews))
	rt.handle("PATCH /api/v1/sources/{id}", crudPatch(m, sourceColumns, (*sourceInput).apply, sourceViews))
	rt.handle("DELETE /api/v1/sources/{id}", crudDelete[store.SyncSource](m, detachSource))
	rt.handle("POST /api/v1/sources/{id}/sync", m.syncSource)

	rt.handle("GET /api/v1/connections", m.listConnections)
	rt.handle("GET /api/v1/sessions", m.listSessions)
	rt.handle("GET /api/v1/stats/traffic", m.trafficStats)

	rt.handle("GET /api/v1/settings", m.getSettings)
	rt.handle("PUT /api/v1/settings", m.putSettings)
	rt.handle("GET /api/v1/derpmap", m.getDERPMap)

	rt.handle("/api/v1/", func(http.ResponseWriter, *http.Request) error { return errNotFound })

	return m.authorize(rt)
}

func (m *Manager) authorize(next http.Handler, extra ...string) http.Handler {
	tokens := append([]string{m.adminToken}, extra...)

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !tokenMatches(bearerToken(r), tokens...) {
			fail(w, errUnauthorized)

			return
		}

		next.ServeHTTP(w, r)
	})
}
