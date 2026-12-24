package view

import (
	"cmp"
	"slices"
	"time"

	"github.com/Sn0wo2/derpctl/internal/storage"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/samber/lo"
	"gorm.io/gorm"
)

type Source interface {
	Changed()
	Live() []wire.LiveConn
}

type View struct {
	DB     *gorm.DB
	Source Source
}

func (v View) Names(table string, ids []uint) (map[uint]string, error) {
	type nameRow struct {
		ID   uint
		Name string
	}

	rows, err := storage.FindIn[nameRow](v.DB.Table(table), "id", ids, "id", "name")
	if err != nil {
		return nil, err
	}

	return lo.Associate(rows, func(row nameRow) (uint, string) { return row.ID, row.Name }), nil
}

func (v View) DeviceRefs(conns []wire.LiveConn) (map[string]storage.Device, error) {
	devices, err := storage.FindIn[storage.Device](v.DB, "node_key", lo.Map(conns, func(c wire.LiveConn, _ int) string { return c.NodeKey }), "id", "user_id", "name", "node_key")
	if err != nil {
		return nil, err
	}

	return lo.KeyBy(devices, func(d storage.Device) string { return d.NodeKey }), nil
}

func (v View) Users(rows []storage.User) ([]wire.UserView, error) {
	out := make([]wire.UserView, len(rows))
	if len(rows) == 0 {
		return out, nil
	}

	devices, err := storage.Counts(v.DB.Model(&storage.Device{}), "user_id", lo.Map(rows, func(u storage.User, _ int) uint { return u.ID }))
	if err != nil {
		return nil, err
	}

	groups, err := v.Names("groups", lo.FilterMap(rows, func(u storage.User, _ int) (uint, bool) { return lo.FromPtr(u.GroupID), u.GroupID != nil }))
	if err != nil {
		return nil, err
	}

	live := v.Source.Live()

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
		out[i] = wire.UserView{
			ID: u.ID, Name: u.Name, Note: u.Note,
			GroupID: u.GroupID, Source: u.Source, Banned: u.Banned,
			BanReason: u.BanReason, ExpiresAt: u.ExpiresAt, Limits: wire.Limits(u.Limits),
			Usage: wire.Usage(u.Usage), KickSeq: u.KickSeq, CreatedAt: u.CreatedAt,
			UpdatedAt: u.UpdatedAt,
		}

		out[i].Devices, out[i].Connections, out[i].QuotaExceeded = devices[u.ID], conns[u.ID], u.Exceeded(u.Usage)
		if u.GroupID != nil {
			out[i].GroupName = groups[*u.GroupID]
		}
	}

	return out, nil
}

func (v View) Devices(rows []storage.Device) ([]wire.DeviceView, error) {
	out := make([]wire.DeviceView, len(rows))
	if len(rows) == 0 {
		return out, nil
	}

	userRows, err := storage.FindIn[storage.User](v.DB, "id", lo.FilterMap(rows, func(d storage.Device, _ int) (uint, bool) { return lo.FromPtr(d.UserID), d.UserID != nil }))
	if err != nil {
		return nil, err
	}

	users := make(map[uint]*storage.User, len(userRows))
	for i := range userRows {
		users[userRows[i].ID] = &userRows[i]
	}

	live := lo.CountValuesBy(v.Source.Live(), func(c wire.LiveConn) string { return c.NodeKey })

	now := time.Now()

	for i, d := range rows {
		out[i] = wire.DeviceView{
			ID: d.ID, UserID: d.UserID, Name: d.Name,
			NodeKey: d.NodeKey, Note: d.Note, Source: d.Source,
			Active: d.Active, Banned: d.Banned, BanReason: d.BanReason,
			ExpiresAt: d.ExpiresAt, Limits: wire.Limits(d.Limits), Usage: wire.Usage(d.Usage),
			KickSeq: d.KickSeq, LastSeenAt: d.LastSeenAt, CreatedAt: d.CreatedAt,
			UpdatedAt: d.UpdatedAt,
		}

		var user *storage.User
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

func (v View) Workers(rows []storage.Worker) ([]wire.WorkerView, error) {
	out := make([]wire.WorkerView, len(rows))
	if len(rows) == 0 {
		return out, nil
	}

	conns := lo.CountValuesBy(v.Source.Live(), func(c wire.LiveConn) uint { return c.WorkerID })

	now := time.Now()

	for i, w := range rows {
		out[i] = wire.WorkerView{
			ID: w.ID, Name: w.Name, Enabled: w.Enabled,
			APIURL: w.APIURL, RegionID: w.RegionID, RegionCode: w.RegionCode,
			RegionName: w.RegionName, HostName: w.HostName, IPv4: w.IPv4,
			IPv6: w.IPv6, STUNPort: w.STUNPort, DERPPort: w.DERPPort,
			STUNOnly: w.STUNOnly, CanPort80: w.CanPort80, CertName: w.CertName,
			InsecureForTests: w.InsecureForTests, PublicKey: w.PublicKey, Version: w.Version,
			LastSeenAt: w.LastSeenAt, LastAddr: w.LastAddr, AppliedRevision: w.AppliedRevision,
			TotalUp: w.TotalUp, TotalDown: w.TotalDown, CreatedAt: w.CreatedAt,
			UpdatedAt: w.UpdatedAt,
		}
		out[i].Online, out[i].Connections, out[i].HasAPIToken = w.Online(now), conns[w.ID], w.APIToken != ""
	}

	return out, nil
}

func (v View) Groups(rows []storage.Group) ([]wire.GroupView, error) {
	out := make([]wire.GroupView, len(rows))
	if len(rows) == 0 {
		return out, nil
	}

	ids := lo.Map(rows, func(g storage.Group, _ int) uint { return g.ID })

	users, err := storage.Counts(v.DB.Model(&storage.User{}), "group_id", ids)
	if err != nil {
		return nil, err
	}

	grants, err := storage.FindIn[storage.GroupWorker](v.DB, "group_id", ids)
	if err != nil {
		return nil, err
	}

	workers := lo.GroupByMap(grants, func(g storage.GroupWorker) (uint, uint) { return g.GroupID, g.WorkerID })

	for i, g := range rows {
		out[i] = wire.GroupView{
			ID: g.ID, Name: g.Name, Note: g.Note,
			CreatedAt: g.CreatedAt, UpdatedAt: g.UpdatedAt,
		}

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
	out := make([]wire.ConnView, len(conns))
	if len(conns) == 0 {
		return out, nil
	}

	refs, err := v.DeviceRefs(conns)
	if err != nil {
		return nil, err
	}

	workerNames, err := v.Names("workers", lo.Map(conns, func(c wire.LiveConn, _ int) uint { return c.WorkerID }))
	if err != nil {
		return nil, err
	}

	userNames, err := v.Names("users", lo.FilterMapToSlice(refs, func(_ string, d storage.Device) (uint, bool) { return lo.FromPtr(d.UserID), d.UserID != nil }))
	if err != nil {
		return nil, err
	}

	for i, c := range conns {
		out[i] = wire.ConnView{
			LiveConn: c, WorkerName: workerNames[c.WorkerID],
		}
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

func (v View) Sessions(rows []storage.Session) ([]wire.SessionView, error) {
	out := make([]wire.SessionView, len(rows))
	if len(rows) == 0 {
		return out, nil
	}

	workerNames, err := v.Names("workers", lo.Map(rows, func(s storage.Session, _ int) uint { return s.WorkerID }))
	if err != nil {
		return nil, err
	}

	deviceNames, err := v.Names("devices", lo.Map(rows, func(s storage.Session, _ int) uint { return s.DeviceID }))
	if err != nil {
		return nil, err
	}

	userNames, err := v.Names("users", lo.Map(rows, func(s storage.Session, _ int) uint { return s.UserID }))
	if err != nil {
		return nil, err
	}

	for i, s := range rows {
		out[i] = wire.SessionView{
			Transport: s.Transport, ID: s.ID, WorkerID: s.WorkerID,
			DeviceID: s.DeviceID, UserID: s.UserID, NodeKey: s.NodeKey,
			ConnID: s.ConnID, Remote: s.Remote, StartedAt: s.StartedAt,
			EndedAt: s.EndedAt, Up: s.Up, Down: s.Down,
			Reason: s.Reason,
		}
		out[i].WorkerName, out[i].DeviceName, out[i].UserName = workerNames[s.WorkerID], deviceNames[s.DeviceID], userNames[s.UserID]
	}

	return out, nil
}
