package api

import (
	"net/http"

	httpx "github.com/Sn0wo2/derpctl/internal/common/http"
	devices "github.com/Sn0wo2/derpctl/internal/control/api/handler/v1/devices/api"
	groups "github.com/Sn0wo2/derpctl/internal/control/api/handler/v1/groups/api"
	settings "github.com/Sn0wo2/derpctl/internal/control/api/handler/v1/settings/api"
	statshandler "github.com/Sn0wo2/derpctl/internal/control/api/handler/v1/stats/api"
	users "github.com/Sn0wo2/derpctl/internal/control/api/handler/v1/users/api"
	workers "github.com/Sn0wo2/derpctl/internal/control/api/handler/v1/workers/api"
	"github.com/Sn0wo2/derpctl/internal/control/api/middleware"
	"github.com/Sn0wo2/derpctl/internal/control/api/view"
	"github.com/labstack/echo/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"gorm.io/gorm"
)

type Config struct {
	DB           *gorm.DB
	Source       view.Source
	Registry     *prometheus.Registry
	AdminToken   string
	MetricsToken string
	Version      string
}

func New(cfg Config) *echo.Echo {
	e := echo.New()
	e.HTTPErrorHandler = httpx.ErrorHandler
	v1 := e.Group("/v1", middleware.Auth{Tokens: []string{cfg.AdminToken}}.Handle)
	devices.New(cfg.DB, cfg.Source).Register(v1)
	groups.New(cfg.DB, cfg.Source).Register(v1)
	users.New(cfg.DB, cfg.Source).Register(v1)
	workers.New(cfg.DB, cfg.Source).Register(v1)
	statshandler.New(cfg.DB, cfg.Source, cfg.Version).Register(v1)
	settingsHandler := settings.New(cfg.DB, cfg.AdminToken)
	settingsHandler.Register(v1)
	settingsHandler.Files(e.Group("/derpmap"))

	notFound := func(*echo.Context) error { return httpx.NotFound() }
	v1.RouteNotFound("", notFound)
	v1.RouteNotFound("/*", notFound)
	e.GET("/metrics", echo.WrapHandler(promhttp.HandlerFor(cfg.Registry, promhttp.HandlerOpts{})),
		middleware.Auth{Tokens: []string{cfg.AdminToken, cfg.MetricsToken}}.Handle)
	e.GET("/healthz", func(c *echo.Context) error { return c.String(http.StatusOK, "ok") })
	e.RouteNotFound("/*", func(c *echo.Context) error {
		c.Response().Header().Set(echo.HeaderContentType, "text/plain; charset=utf-8")
		c.Response().WriteHeader(http.StatusNotFound)
		_, err := c.Response().Write([]byte("404 page not found\n"))

		return err
	})

	return e
}
