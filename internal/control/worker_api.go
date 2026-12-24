package control

import (
	"crypto/subtle"
	"expvar"
	"net/http"
	"strconv"
	"strings"

	httpx "github.com/Sn0wo2/derpctl/internal/common/http"
	"github.com/Sn0wo2/derpctl/internal/dispatch"
	"github.com/Sn0wo2/derpctl/internal/router"
	"github.com/Sn0wo2/derpctl/internal/stats"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/labstack/echo/v5"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/veynu/nodus"
	"tailscale.com/derp/derpserver"
	"tailscale.com/tsweb/varz"
)

const maxRecords = 2000

type WorkerAPI struct {
	app      *nodus.Context
	token    string
	info     func() wire.WorkerInfo
	router   *router.Router
	dispatch *dispatch.Dispatcher
	ledger   *stats.Ledger
	metrics  *stats.WorkerMetrics
	derp     *derpserver.Server
}

func NewWorkerAPI(app *nodus.Context, token string, info func() wire.WorkerInfo, r *router.Router, d *dispatch.Dispatcher, l *stats.Ledger, m *stats.WorkerMetrics, derp *derpserver.Server) *WorkerAPI {
	return &WorkerAPI{app: app, token: token, info: info, router: r, dispatch: d, ledger: l, metrics: m, derp: derp}
}

func (a *WorkerAPI) Register(e *echo.Echo) {
	if a.token == "" {
		return
	}

	raw := func(h http.HandlerFunc) echo.HandlerFunc {
		return func(c *echo.Context) error {
			h(c.Response(), c.Request())

			return nil
		}
	}

	authenticate := func(next echo.HandlerFunc) echo.HandlerFunc {
		want := []byte(a.token)

		return func(c *echo.Context) error {
			scheme, token, _ := strings.Cut(c.Request().Header.Get("Authorization"), " ")
			if !strings.EqualFold(scheme, "Bearer") || subtle.ConstantTimeCompare([]byte(strings.TrimSpace(token)), want) != 1 {
				return httpx.Unauthorized()
			}

			if !a.app.Begin() {
				return echo.NewHTTPError(http.StatusServiceUnavailable, "shutting down")
			}

			defer a.app.End()

			return next(c)
		}
	}
	e.GET("/metrics", func(c *echo.Context) error {
		promhttp.HandlerFor(a.metrics.Registry(), promhttp.HandlerOpts{DisableCompression: true}).ServeHTTP(c.Response(), c.Request())
		varz.WritePrometheusExpvar(c.Response(), expvar.KeyValue{Key: "derp", Value: a.derp.ExpVar(false)})

		return nil
	}, authenticate)
	e.GET("/debug/clients", raw(a.derp.ServeDebugClients), authenticate)
	g := e.Group("/worker/v1", authenticate)
	g.GET("/info", func(c *echo.Context) error { return c.JSON(http.StatusOK, a.info()) })
	g.PUT("/policy", func(c *echo.Context) error {
		if r := c.Request(); r.Body == nil || r.Body == http.NoBody || r.ContentLength == 0 {
			return &httpx.Error{Status: http.StatusBadRequest, Message: "invalid policy"}
		}

		var p wire.Policy
		if err := httpx.Bind(c, &p); err != nil {
			return err
		}

		if err := a.router.Update(p, a.dispatch.SnapshotConns(), a.dispatch.Kick); err != nil {
			return echo.NewHTTPError(http.StatusInternalServerError, "persist policy failed: "+err.Error())
		}

		return c.NoContent(http.StatusNoContent)
	})
	g.GET("/records", func(c *echo.Context) error {
		limit := maxRecords
		if n, err := strconv.Atoi(c.QueryParam("limit")); err == nil && n > 0 {
			limit = min(n, maxRecords)
		}

		recs, err := a.ledger.Read(limit)
		if err != nil {
			return httpx.Internal()
		}

		return c.JSON(http.StatusOK, wire.RecordsResponse{
			StreamID: a.ledger.StreamID(),
			Info:     a.info(),
			Records:  recs,
			Conns:    a.dispatch.LiveConns(),
		})
	})
	g.POST("/ack", func(c *echo.Context) error {
		if r := c.Request(); r.Body == nil || r.Body == http.NoBody || r.ContentLength == 0 {
			return &httpx.Error{Status: http.StatusBadRequest, Message: "invalid request"}
		}

		var req wire.AckRequest
		if err := httpx.Bind(c, &req); err != nil {
			return err
		}

		if err := a.ledger.Ack(req.Seq); err != nil {
			return httpx.Internal()
		}

		return c.NoContent(http.StatusNoContent)
	})
}
