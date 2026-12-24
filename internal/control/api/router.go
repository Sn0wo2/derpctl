package api

import (
	"net/http"

	"github.com/Sn0wo2/derpctl/internal/common"
	"github.com/Sn0wo2/derpctl/internal/control/api/handler/v1/devices"
	"github.com/Sn0wo2/derpctl/internal/control/api/handler/v1/groups"
	"github.com/Sn0wo2/derpctl/internal/control/api/handler/v1/settings"
	"github.com/Sn0wo2/derpctl/internal/control/api/handler/v1/stats"
	"github.com/Sn0wo2/derpctl/internal/control/api/handler/v1/users"
	"github.com/Sn0wo2/derpctl/internal/control/api/handler/v1/workers"
	"github.com/Sn0wo2/derpctl/internal/control/api/httpx"
	"github.com/Sn0wo2/derpctl/internal/control/api/view"
	"github.com/labstack/echo/v5"
	"gorm.io/gorm"
)

type Config struct {
	LocalID    uint
	DB         *gorm.DB
	Source     view.Source
	AdminToken string
	Version    string
}

func New(cfg Config) *echo.Echo {
	e := echo.New()
	e.HTTPErrorHandler = httpx.ErrorHandler
	v1 := e.Group("/v1", func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c *echo.Context) error {
			if !common.MatchToken(common.Bearer(c.Request()), cfg.AdminToken) {
				return httpx.ErrUnauthorized
			}

			return next(c)
		}
	})
	views := view.View{DB: cfg.DB, Source: cfg.Source}
	devices.Register(v1, views)
	groups.Register(v1, views)
	users.Register(v1, views)
	workers.Register(v1, views, cfg.LocalID)
	stats.Register(v1, views, cfg.Version)
	settings.Register(v1, e, cfg.DB, cfg.AdminToken)

	notFound := func(*echo.Context) error { return httpx.ErrNotFound }
	v1.RouteNotFound("", notFound)
	v1.RouteNotFound("/*", notFound)
	e.RouteNotFound("/*", func(c *echo.Context) error {
		c.Response().Header().Set(echo.HeaderContentType, "text/plain; charset=utf-8")
		c.Response().WriteHeader(http.StatusNotFound)
		_, err := c.Response().Write([]byte("404 page not found\n"))

		return err
	})

	return e
}
