package core

import (
	"net/http"
	"strconv"

	"github.com/Sn0wo2/derpctl/internal/common"
	"github.com/Sn0wo2/derpctl/internal/control/api/httpx"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/labstack/echo/v5"
	"github.com/veynu/nodus"
)

func (w *Worker) RegisterAPI(e *echo.Echo, app *nodus.Context) {
	token := w.cfg.APIToken
	if token == "" {
		return
	}

	g := e.Group("/worker/v1", func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c *echo.Context) error {
			if !common.MatchToken(common.Bearer(c.Request()), token) {
				return httpx.ErrUnauthorized
			}

			if !app.Begin() {
				return echo.NewHTTPError(http.StatusServiceUnavailable, "shutting down")
			}

			defer app.End()

			return next(c)
		}
	})
	g.PUT("/policy", func(c *echo.Context) error {
		if r := c.Request(); r.Body == nil || r.Body == http.NoBody || r.ContentLength == 0 {
			return &echo.HTTPError{Code: http.StatusBadRequest, Message: "invalid policy"}
		}

		var p wire.Policy
		if err := httpx.Bind(c, &p); err != nil {
			return err
		}

		if err := w.router.Update(p, w.dispatch.SnapshotConns(), w.dispatch.Kick); err != nil {
			return echo.NewHTTPError(http.StatusInternalServerError, "persist policy failed: "+err.Error())
		}

		return c.NoContent(http.StatusNoContent)
	})
	g.GET("/records", func(c *echo.Context) error {
		limit := wire.MaxRecords
		if n, err := strconv.Atoi(c.QueryParam("limit")); err == nil && n > 0 {
			limit = min(n, wire.MaxRecords)
		}

		recs, err := w.ledger.Read(limit)
		if err != nil {
			return httpx.ErrInternal
		}

		info := w.info
		info.AppliedRevision = w.router.Revision()

		return c.JSON(http.StatusOK, wire.RecordsResponse{
			StreamID: w.ledger.StreamID,
			Info:     info,
			Records:  recs,
			Conns:    w.dispatch.LiveConns(),
		})
	})
	g.POST("/ack", func(c *echo.Context) error {
		if r := c.Request(); r.Body == nil || r.Body == http.NoBody || r.ContentLength == 0 {
			return &echo.HTTPError{Code: http.StatusBadRequest, Message: "invalid request"}
		}

		var req wire.AckRequest
		if err := httpx.Bind(c, &req); err != nil {
			return err
		}

		if err := w.ledger.Ack(req.Seq); err != nil {
			return httpx.ErrInternal
		}

		return c.NoContent(http.StatusNoContent)
	})
}
