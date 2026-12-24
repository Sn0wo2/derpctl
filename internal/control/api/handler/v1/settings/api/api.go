package api

import (
	"cmp"
	"net/http"
	"strconv"

	"github.com/Sn0wo2/derpctl/internal/common/auth"
	httpx "github.com/Sn0wo2/derpctl/internal/common/http"
	"github.com/Sn0wo2/derpctl/internal/derpmap"
	"github.com/Sn0wo2/derpctl/internal/storage"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/labstack/echo/v5"
	"gorm.io/gorm"
	"tailscale.com/tailcfg"
)

const (
	settingDERPMapKey         = "derpmap_token"
	settingOmitDefaultRegions = "omit_default_regions"
)

var derpFormats = map[string]struct {
	render      func(*tailcfg.DERPMap) ([]byte, error)
	contentType string
}{
	"tailscale":      {derpmap.TailscalePolicy, "application/json"},
	"headscale":      {derpmap.HeadscaleJSON, "application/json"},
	"headscale-yaml": {derpmap.HeadscaleYAML, "application/yaml"},
}

type Handler struct {
	DB         *gorm.DB
	AdminToken string
}

func New(db *gorm.DB, adminToken string) *Handler { return &Handler{DB: db, AdminToken: adminToken} }

func (h *Handler) Register(g *echo.Group) {
	g.GET("/settings", func(c *echo.Context) error {
		s, err := h.Load()
		if err != nil {
			return err
		}

		return c.JSON(http.StatusOK, s)
	})
	g.PUT("/settings", func(c *echo.Context) error {
		var in wire.SettingsInput
		if err := httpx.Bind(c, &in); err != nil {
			return err
		}

		err := h.DB.Transaction(func(tx *gorm.DB) error {
			if in.DERPMapToken != nil {
				if err := storage.SetSetting(tx, settingDERPMapKey, *in.DERPMapToken); err != nil {
					return err
				}
			}

			if in.OmitDefaultRegions != nil {
				return storage.SetSetting(tx, settingOmitDefaultRegions, strconv.FormatBool(*in.OmitDefaultRegions))
			}

			return nil
		})
		if err != nil {
			return err
		}

		s, err := h.Load()
		if err != nil {
			return err
		}

		return c.JSON(http.StatusOK, s)
	})
	g.GET("/derpmap", func(c *echo.Context) error {
		format := cmp.Or(c.QueryParam("format"), "tailscale")
		if _, ok := derpFormats[format]; !ok {
			return httpx.Invalid("format must be tailscale, headscale or headscale-yaml")
		}

		s, err := h.Load()
		if err != nil {
			return err
		}

		return h.Write(c, format, s.OmitDefaultRegions)
	})
}

func (h *Handler) Files(g *echo.Group) {
	for _, f := range []struct{ file, format string }{
		{"tailscale.json", "tailscale"},
		{"headscale.json", "headscale"},
		{"headscale.yaml", "headscale-yaml"},
	} {
		g.GET("/"+f.file, func(c *echo.Context) error {
			s, err := h.Load()
			if err != nil {
				return err
			}

			if s.DERPMapToken != "" && !auth.Match(c.QueryParam("token"), s.DERPMapToken) &&
				!auth.Match(auth.Bearer(c.Request()), s.DERPMapToken, h.AdminToken) {
				return httpx.Unauthorized()
			}

			return h.Write(c, f.format, s.OmitDefaultRegions)
		})
	}
}

func (h *Handler) Load() (wire.SettingsView, error) {
	token, err := storage.GetSetting(h.DB, settingDERPMapKey)
	if err != nil {
		return wire.SettingsView{}, err
	}

	omit, err := storage.GetSetting(h.DB, settingOmitDefaultRegions)
	if err != nil {
		return wire.SettingsView{}, err
	}

	return wire.SettingsView{DERPMapToken: token, OmitDefaultRegions: omit != "false"}, nil
}

func (h *Handler) Write(c *echo.Context, format string, omitDefaults bool) error {
	var workers []storage.Worker
	if err := h.DB.Where("enabled = ?", true).Order("region_id").Find(&workers).Error; err != nil {
		return err
	}

	f := derpFormats[format]

	body, err := f.render(derpmap.Build(workers, omitDefaults))
	if err != nil {
		return err
	}

	return c.Blob(http.StatusOK, f.contentType, body)
}
