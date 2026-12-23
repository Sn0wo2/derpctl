package view

import (
	"cmp"
	"slices"
	"time"

	"github.com/Sn0wo2/derpctl/internal/hub"
	"github.com/Sn0wo2/derpctl/internal/store"
	"github.com/Sn0wo2/derpctl/internal/utils"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/samber/lo"
	"gorm.io/gorm"
)

type View struct {
	DB  *gorm.DB
	Hub *hub.Hub
}
type NameRow struct {
	ID   uint
	Name string
}

func (v View) Names(table string, ids []uint) (map[uint]string, error) {
	rows, err := (utils.CRUD{}).FindIn[NameRow](v.DB.Table(table), "id", ids, "id", "name")
	if err != nil {
		return nil, err
	}

	names := make(map[uint]string, len(rows))
	for _, row := range rows {
		names[row.ID] = row.Name
	}

	return names, nil
}

func (v View) DeviceRefs(conns []wire.LiveConn) (map[string]store.Device, error) {
	devices, err := (utils.CRUD{}).FindIn[store.Device](v.DB, "node_key", lo.Map(conns, func(c wire.LiveConn, _ int) string { return c.NodeKey }), "id", "user_id", "name", "node_key")
	if err != nil {
		return nil, err
	}

	refs := make(map[string]store.Device, len(devices))
	for _, d := range devices {
		refs[d.NodeKey] = d
	}

	return refs, nil
}

func (v View) Users(rows []store.User) ([]wire.UserView, error) {
	out, err := (utils.CRUD{}).Project[store.User, wire.UserView](rows)
	if err != nil || len(rows) == 0 {
		return out, err
	}

	devices, err := (utils.CRUD{}).Counts(v.DB.Model(&store.Device{}), "user_id", lo.Map(rows, func(u store.User, _ int) uint { return u.ID }))
	if err != nil {
		return nil, err
	}

	groups, err := v.Names("groups", lo.FilterMap(rows, func(u store.User, _ int) (uint, bool) { return lo.FromPtr(u.GroupID), u.GroupID != nil }))
	if err != nil {
		return nil, err
	}

	live := v.Hub.Live()

	refs, err := v.DeviceRefs(live)
	if err != nil {
		return nil, err
	}

	conns := map[uint]int{}

	for _, c := range live {
		if d, ok := refs[c.NodeKey]; ok && d.UserID != nil {
			conns[*d.UserID]++
		}
	}

	for i, u := range rows {
		out[i].Devices, out[i].Connections, out[i].QuotaExceeded = devices[u.ID], conns[u.ID], u.Exceeded(u.Usage)
		if u.GroupID != nil {
			out[i].GroupName = groups[*u.GroupID]
		}
	}

	return out, nil
}

func (v View) Devices(rows []store.Device) ([]wire.DeviceView, error) {
	out, err := (utils.CRUD{}).Project[store.Device, wire.DeviceView](rows)
	if err != nil || len(rows) == 0 {
		return out, err
	}

	userRows, err := (utils.CRUD{}).FindIn[store.User](v.DB, "id", lo.FilterMap(rows, func(d store.Device, _ int) (uint, bool) { return lo.FromPtr(d.UserID), d.UserID != nil }))
	if err != nil {
		return nil, err
	}

	users := make(map[uint]*store.User, len(userRows))
	for i := range userRows {
		users[userRows[i].ID] = &userRows[i]
	}

	live := map[string]int{}
	for _, c := range v.Hub.Live() {
		live[c.NodeKey]++
	}

	now := time.Now()

	for i, d := range rows {
		var user *store.User
		if d.UserID != nil {
			user = users[*d.UserID]
		}

		out[i].Connections, out[i].QuotaExceeded, out[i].Allowed = live[d.NodeKey], d.Exceeded(d.Usage), d.Allowed(user, now)
		if user != nil {
			out[i].UserName = user.Name
		}
	}

	return out, nil
}

func (v View) Workers(rows []store.Worker) ([]wire.WorkerView, error) {
	out, err := (utils.CRUD{}).Project[store.Worker, wire.WorkerView](rows)
	if err != nil || len(rows) == 0 {
		return out, err
	}

	conns := map[uint]int{}
	for _, c := range v.Hub.Live() {
		conns[c.WorkerID]++
	}

	now := time.Now()
	for i, w := range rows {
		out[i].Online, out[i].Connections, out[i].HasAPIToken = w.Online(now), conns[w.ID], w.APIToken != ""
	}

	return out, nil
}

func (v View) Groups(rows []store.Group) ([]wire.GroupView, error) {
	out, err := (utils.CRUD{}).Project[store.Group, wire.GroupView](rows)
	if err != nil || len(rows) == 0 {
		return out, err
	}

	ids := lo.Map(rows, func(g store.Group, _ int) uint { return g.ID })

	users, err := (utils.CRUD{}).Counts(v.DB.Model(&store.User{}), "group_id", ids)
	if err != nil {
		return nil, err
	}

	grants, err := (utils.CRUD{}).FindIn[store.GroupWorker](v.DB, "group_id", ids)
	if err != nil {
		return nil, err
	}

	workers := make(map[uint][]uint, len(grants))
	for _, g := range grants {
		workers[g.GroupID] = append(workers[g.GroupID], g.WorkerID)
	}

	for i, g := range rows {
		workerIDs := workers[g.ID]
		if workerIDs == nil {
			workerIDs = []uint{}
		}

		slices.Sort(workerIDs)
		out[i].Users, out[i].WorkerIDs = users[g.ID], workerIDs
	}

	return out, nil
}

func (v View) Connections(conns []wire.LiveConn) ([]wire.ConnView, error) {
	out, err := (utils.CRUD{}).Project[wire.LiveConn, wire.ConnView](conns)
	if err != nil || len(conns) == 0 {
		return out, err
	}

	refs, err := v.DeviceRefs(conns)
	if err != nil {
		return nil, err
	}

	workerNames, err := v.Names("workers", lo.Map(conns, func(c wire.LiveConn, _ int) uint { return c.WorkerID }))
	if err != nil {
		return nil, err
	}

	userNames, err := v.Names("users", lo.FilterMap(lo.Values(refs), func(d store.Device, _ int) (uint, bool) { return lo.FromPtr(d.UserID), d.UserID != nil }))
	if err != nil {
		return nil, err
	}

	for i, c := range conns {
		out[i].WorkerName = workerNames[c.WorkerID]
		if d, ok := refs[c.NodeKey]; ok {
			out[i].DeviceID, out[i].DeviceName = d.ID, d.Name
			if d.UserID != nil {
				out[i].UserID, out[i].UserName = *d.UserID, userNames[*d.UserID]
			}
		}
	}

	slices.SortFunc(out, func(a, b wire.ConnView) int {
		return cmp.Or(b.StartedAt.Compare(a.StartedAt), cmp.Compare(a.ID, b.ID))
	})

	return out, nil
}

func (v View) Sessions(rows []store.Session) ([]wire.SessionView, error) {
	out, err := (utils.CRUD{}).Project[store.Session, wire.SessionView](rows)
	if err != nil || len(rows) == 0 {
		return out, err
	}

	workerNames, err := v.Names("workers", lo.Map(rows, func(s store.Session, _ int) uint { return s.WorkerID }))
	if err != nil {
		return nil, err
	}

	deviceNames, err := v.Names("devices", lo.Map(rows, func(s store.Session, _ int) uint { return s.DeviceID }))
	if err != nil {
		return nil, err
	}

	userNames, err := v.Names("users", lo.Map(rows, func(s store.Session, _ int) uint { return s.UserID }))
	if err != nil {
		return nil, err
	}

	for i, s := range rows {
		out[i].WorkerName, out[i].DeviceName, out[i].UserName = workerNames[s.WorkerID], deviceNames[s.DeviceID], userNames[s.UserID]
	}

	return out, nil
}
