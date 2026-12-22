package manager

import (
	"cmp"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/Sn0wo2/derpctl/internal/store"
)

const (
	groupTotal = "total"
	maxPoints  = 10000
)

var groupColumns = map[string]string{"user": "user_id", "device": "device_id", "worker": "worker_id", groupTotal: ""}

type overviewView struct {
	Workers struct {
		Total  int `json:"total"`
		Online int `json:"online"`
	} `json:"workers"`
	Users       int64 `json:"users"`
	Devices     int64 `json:"devices"`
	Connections int   `json:"connections"`
	Traffic     struct {
		Up        int64 `json:"up"`
		Down      int64 `json:"down"`
		TodayUp   int64 `json:"today_up"`
		TodayDown int64 `json:"today_down"`
	} `json:"traffic"`
	Version string `json:"version"`
}

type bucketRow struct {
	Bucket time.Time
	ID     uint
	Up     int64
	Down   int64
}

type statsPoint struct {
	T    time.Time `json:"t"`
	Up   int64     `json:"up"`
	Down int64     `json:"down"`
}

type statsSeries struct {
	ID     uint         `json:"id"`
	Name   string       `json:"name"`
	Points []statsPoint `json:"points"`
}

type statsTotal struct {
	ID   uint   `json:"id"`
	Name string `json:"name"`
	Up   int64  `json:"up"`
	Down int64  `json:"down"`
}

type statsView struct {
	Granularity string        `json:"granularity"`
	From        time.Time     `json:"from"`
	To          time.Time     `json:"to"`
	Series      []statsSeries `json:"series"`
	Totals      []statsTotal  `json:"totals"`
}

func (m *Manager) overview(w http.ResponseWriter, _ *http.Request) error {
	var workers []store.Worker
	if err := m.db.Select("id", "last_seen_at", "total_up", "total_down").Find(&workers).Error; err != nil {
		return err
	}

	now := time.Now().UTC()
	view := overviewView{Connections: len(m.hub.Live()), Version: m.cfg.Version}
	view.Workers.Total = len(workers)

	for _, worker := range workers {
		if worker.Online(now) {
			view.Workers.Online++
		}

		view.Traffic.Up += worker.TotalUp
		view.Traffic.Down += worker.TotalDown
	}

	if err := m.db.Model(&store.User{}).Count(&view.Users).Error; err != nil {
		return err
	}

	if err := m.db.Model(&store.Device{}).Count(&view.Devices).Error; err != nil {
		return err
	}

	midnight := now.Truncate(24 * time.Hour)

	var today struct{ Up, Down int64 }

	err := m.db.Model(&store.TrafficDaily{}).Select("COALESCE(SUM(up), 0) AS up, COALESCE(SUM(down), 0) AS down").
		Where("bucket >= ? AND bucket < ?", midnight, midnight.Add(24*time.Hour)).Scan(&today).Error
	if err != nil {
		return err
	}

	view.Traffic.TodayUp, view.Traffic.TodayDown = today.Up, today.Down
	writeJSON(w, http.StatusOK, view)

	return nil
}

func (m *Manager) trafficStats(w http.ResponseWriter, r *http.Request) error {
	query := r.URL.Query()

	groupBy := cmp.Or(query.Get("group_by"), groupTotal)

	column, ok := groupColumns[groupBy]
	if !ok {
		return invalid("group_by must be user, device, worker or total")
	}

	var (
		model      any
		step, span time.Duration
	)

	granularity := cmp.Or(query.Get("granularity"), "hour")

	switch granularity {
	case "hour":
		model, step, span = &store.TrafficHourly{}, time.Hour, 24*time.Hour
	case "day":
		model, step, span = &store.TrafficDaily{}, 24*time.Hour, 30*24*time.Hour
	default:
		return invalid("granularity must be hour or day")
	}

	to, err := timeParam(query.Get("to"), "to", time.Now().UTC())
	if err != nil {
		return err
	}

	from, err := timeParam(query.Get("from"), "from", to.Add(-span))
	if err != nil {
		return err
	}

	if !from.Before(to) {
		return invalid("from must be before to")
	}

	id, err := uintParam(r, "id")
	if err != nil {
		return err
	}

	if id != nil && column == "" {
		return invalid("id requires group_by=user, device or worker")
	}

	from = from.Truncate(step)
	if end := to.Truncate(step); end.Before(to) {
		to = end.Add(step)
	}

	tx := m.db.Model(model).Where("bucket >= ? AND bucket < ?", from, to)
	idExpr, group := "0", "bucket"

	if column != "" {
		idExpr, group = column, "bucket, "+column

		if id != nil {
			tx = tx.Where(column+" = ?", *id)
		}
	}

	var rows []bucketRow

	sums := "SUM(up) AS up, SUM(down) AS down"

	switch query.Get("protocol") {
	case "":
	case "relay":
		sums = "SUM(relay_up) AS up, SUM(relay_down) AS down"
	case "derp":
		sums = "SUM(up-relay_up) AS up, SUM(down-relay_down) AS down"
	default:
		return invalid("protocol must be derp or relay")
	}

	err = tx.Select("bucket, " + idExpr + " AS id, " + sums).
		Group(group).Order("bucket").Limit(maxPoints + 1).Scan(&rows).Error
	if err != nil {
		return err
	}

	if len(rows) > maxPoints {
		return invalid("more than %d data points; narrow the time range or filter by id", maxPoints)
	}

	view, err := m.buildStats(groupBy, rows)
	if err != nil {
		return err
	}

	view.Granularity, view.From, view.To = granularity, from, to
	writeJSON(w, http.StatusOK, view)

	return nil
}

func (m *Manager) buildStats(groupBy string, rows []bucketRow) (statsView, error) {
	series := map[uint]*statsSeries{}

	for _, row := range rows {
		s, ok := series[row.ID]
		if !ok {
			s = &statsSeries{ID: row.ID, Points: []statsPoint{}}
			series[row.ID] = s
		}

		s.Points = append(s.Points, statsPoint{T: row.Bucket.UTC(), Up: row.Up, Down: row.Down})
	}

	if groupBy == groupTotal && len(series) == 0 {
		series[0] = &statsSeries{Points: []statsPoint{}}
	}

	ids := slices.Sorted(maps.Keys(series))

	names, err := m.seriesNames(groupBy, ids)
	if err != nil {
		return statsView{}, err
	}

	view := statsView{Series: make([]statsSeries, 0, len(ids)), Totals: make([]statsTotal, 0, len(ids))}

	for _, id := range ids {
		s := series[id]

		switch {
		case groupBy == groupTotal:
			s.Name = groupTotal
		case id == 0:
			s.Name = "(unattributed)"
		default:
			s.Name = cmp.Or(names[id], "#"+strconv.FormatUint(uint64(id), 10))
		}

		total := statsTotal{ID: id, Name: s.Name}
		for _, p := range s.Points {
			total.Up += p.Up
			total.Down += p.Down
		}

		view.Series = append(view.Series, *s)
		view.Totals = append(view.Totals, total)
	}

	return view, nil
}

func (m *Manager) seriesNames(groupBy string, ids []uint) (map[uint]string, error) {
	switch groupBy {
	case groupTotal:
		return nil, nil //nolint:nilnil // total grouping has no names
	case "user":
		return m.names("users", ids)
	case "worker":
		return m.names("workers", ids)
	}

	devices, err := findIn[store.Device](m.db, "id", ids, "id", "name", "node_key")
	if err != nil {
		return nil, err
	}

	names := make(map[uint]string, len(devices))
	for _, d := range devices {
		names[d.ID] = cmp.Or(d.Name, d.NodeKey)
	}

	return names, nil
}

func timeParam(s, name string, fallback time.Time) (time.Time, error) {
	if s == "" {
		return fallback, nil
	}

	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return time.Time{}, invalid("%s must be an RFC3339 timestamp", name)
	}

	return t.UTC(), nil
}
