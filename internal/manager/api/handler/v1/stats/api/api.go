package api

import (
	"cmp"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/Sn0wo2/derpctl/internal/hub"
	"github.com/Sn0wo2/derpctl/internal/manager/api/view"
	"github.com/Sn0wo2/derpctl/internal/store"
	"github.com/Sn0wo2/derpctl/internal/utils"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/labstack/echo/v5"
	"gorm.io/gorm"
)

const (
	groupTotal = "total"
	maxPoints  = 10000
)

var groupColumns = map[string]string{"user": "user_id", "device": "device_id", "worker": "worker_id", groupTotal: ""}

type BucketRow struct {
	Bucket time.Time
	ID     uint
	Up     int64
	Down   int64
}
type Handler struct {
	DB      *gorm.DB
	Hub     *hub.Hub
	Version string
}

func New(db *gorm.DB, h *hub.Hub, version string) *Handler {
	return &Handler{DB: db, Hub: h, Version: version}
}

func (h *Handler) Register(g *echo.Group) {
	g.GET("/overview", func(c *echo.Context) error {
		var workers []store.Worker
		if err := h.DB.Select("id", "last_seen_at", "total_up", "total_down").Find(&workers).Error; err != nil {
			return err
		}

		now := time.Now().UTC()
		view := wire.OverviewView{Connections: len(h.Hub.Live()), Version: h.Version}

		view.Workers.Total = len(workers)
		for _, worker := range workers {
			if worker.Online(now) {
				view.Workers.Online++
			}

			view.Traffic.Up += worker.TotalUp
			view.Traffic.Down += worker.TotalDown
		}

		if err := h.DB.Model(&store.User{}).Count(&view.Users).Error; err != nil {
			return err
		}

		if err := h.DB.Model(&store.Device{}).Count(&view.Devices).Error; err != nil {
			return err
		}

		midnight := now.Truncate(24 * time.Hour)

		var today struct{ Up, Down int64 }

		err := h.DB.Model(&store.TrafficDaily{}).Select("COALESCE(SUM(up), 0) AS up, COALESCE(SUM(down), 0) AS down").
			Where("bucket >= ? AND bucket < ?", midnight, midnight.Add(24*time.Hour)).Scan(&today).Error
		if err != nil {
			return err
		}

		view.Traffic.TodayUp, view.Traffic.TodayDown = today.Up, today.Down

		return c.JSON(http.StatusOK, view)
	})
	g.GET("/connections", func(c *echo.Context) error {
		workerID, err := (utils.CRUD{}).QueryID(c, "worker_id")
		if err != nil {
			return err
		}

		userID, err := (utils.CRUD{}).QueryID(c, "user_id")
		if err != nil {
			return err
		}

		deviceID, err := (utils.CRUD{}).QueryID(c, "device_id")
		if err != nil {
			return err
		}

		conns := h.Hub.Live()
		if workerID != nil {
			conns = slices.DeleteFunc(slices.Clone(conns), func(c wire.LiveConn) bool { return c.WorkerID != *workerID })
		}

		views, err := view.View{DB: h.DB, Hub: h.Hub}.Connections(conns)
		if err != nil {
			return err
		}

		views = slices.DeleteFunc(views, func(v wire.ConnView) bool {
			return (userID != nil && v.UserID != *userID) || (deviceID != nil && v.DeviceID != *deviceID)
		})
		c.Response().Header().Set("X-Total-Count", strconv.Itoa(len(views)))

		return c.JSON(http.StatusOK, views)
	})
	g.GET("/sessions", func(c *echo.Context) error {
		tx := h.DB

		for _, filter := range []string{"worker_id", "user_id", "device_id"} {
			id, err := (utils.CRUD{}).QueryID(c, filter)
			if err != nil {
				return err
			}

			if id != nil {
				tx = tx.Where(filter+" = ?", *id)
			}
		}

		return utils.CRUD{}.List(c, tx, view.View{DB: h.DB, Hub: h.Hub}.Sessions, "ended_at DESC, id DESC", nil)
	})
	g.GET("/stats/traffic", func(c *echo.Context) error {
		groupBy := cmp.Or(c.QueryParam("group_by"), groupTotal)

		column, ok := groupColumns[groupBy]
		if !ok {
			return utils.HTTP{}.Invalid("group_by must be user, device, worker or total")
		}

		var (
			model      any
			step, span time.Duration
		)

		granularity := cmp.Or(c.QueryParam("granularity"), "hour")
		switch granularity {
		case "hour":
			model, step, span = &store.TrafficHourly{}, time.Hour, 24*time.Hour
		case "day":
			model, step, span = &store.TrafficDaily{}, 24*time.Hour, 30*24*time.Hour
		default:
			return utils.HTTP{}.Invalid("granularity must be hour or day")
		}

		to, err := (utils.HTTP{}).TimeParam(c.QueryParam("to"), "to", time.Now().UTC())
		if err != nil {
			return err
		}

		from, err := (utils.HTTP{}).TimeParam(c.QueryParam("from"), "from", to.Add(-span))
		if err != nil {
			return err
		}

		if !from.Before(to) {
			return utils.HTTP{}.Invalid("from must be before to")
		}

		id, err := (utils.CRUD{}).QueryID(c, "id")
		if err != nil {
			return err
		}

		if id != nil && column == "" {
			return utils.HTTP{}.Invalid("id requires group_by=user, device or worker")
		}

		from = from.Truncate(step)
		if end := to.Truncate(step); end.Before(to) {
			to = end.Add(step)
		}

		tx := h.DB.Model(model).Where("bucket >= ? AND bucket < ?", from, to)

		idExpr, group := "0", "bucket"
		if column != "" {
			idExpr, group = column, "bucket, "+column
			if id != nil {
				tx = tx.Where(column+" = ?", *id)
			}
		}

		var rows []BucketRow

		sums := "SUM(up) AS up, SUM(down) AS down"

		switch c.QueryParam("protocol") {
		case "":
		case "relay":
			sums = "SUM(relay_up) AS up, SUM(relay_down) AS down"
		case "derp":
			sums = "SUM(up-relay_up) AS up, SUM(down-relay_down) AS down"
		default:
			return utils.HTTP{}.Invalid("protocol must be derp or relay")
		}

		err = tx.Select("bucket, " + idExpr + " AS id, " + sums).
			Group(group).Order("bucket").Limit(maxPoints + 1).Scan(&rows).Error
		if err != nil {
			return err
		}

		if len(rows) > maxPoints {
			return utils.HTTP{}.Invalid("more than %d data points; narrow the time range or filter by id", maxPoints)
		}

		view, err := h.BuildStats(groupBy, rows)
		if err != nil {
			return err
		}

		view.Granularity, view.From, view.To = granularity, from, to

		return c.JSON(http.StatusOK, view)
	})
}

func (h *Handler) BuildStats(groupBy string, rows []BucketRow) (wire.StatsView, error) {
	series := map[uint]*wire.StatsSeries{}
	for _, row := range rows {
		s, ok := series[row.ID]
		if !ok {
			s = &wire.StatsSeries{ID: row.ID, Points: []wire.StatsPoint{}}
			series[row.ID] = s
		}

		s.Points = append(s.Points, wire.StatsPoint{T: row.Bucket.UTC(), Up: row.Up, Down: row.Down})
	}

	if groupBy == groupTotal && len(series) == 0 {
		series[0] = &wire.StatsSeries{Points: []wire.StatsPoint{}}
	}

	ids := slices.Sorted(maps.Keys(series))

	var names map[uint]string

	switch groupBy {
	case groupTotal:
	case "user", "worker":
		var err error
		if names, err = (view.View{DB: h.DB}).Names(groupBy+"s", ids); err != nil {
			return wire.StatsView{}, err
		}
	default:
		var devices []store.Device
		if err := h.DB.Select("id", "name", "node_key").Where("id IN ?", ids).Find(&devices).Error; err != nil {
			return wire.StatsView{}, err
		}

		names = make(map[uint]string, len(devices))
		for _, d := range devices {
			names[d.ID] = cmp.Or(d.Name, d.NodeKey)
		}
	}

	view := wire.StatsView{Series: make([]wire.StatsSeries, 0, len(ids)), Totals: make([]wire.StatsTotal, 0, len(ids))}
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

		total := wire.StatsTotal{ID: id, Name: s.Name}
		for _, p := range s.Points {
			total.Up += p.Up
			total.Down += p.Down
		}

		view.Series = append(view.Series, *s)
		view.Totals = append(view.Totals, total)
	}

	return view, nil
}
