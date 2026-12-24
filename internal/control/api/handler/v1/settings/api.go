package settings

import (
	"net/http"
	"strconv"

	"github.com/Sn0wo2/derpctl/internal/common"
	"github.com/Sn0wo2/derpctl/internal/control/api/httpx"
	"github.com/Sn0wo2/derpctl/internal/derpmap"
	"github.com/Sn0wo2/derpctl/internal/storage"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/labstack/echo/v5"
	"gorm.io/gorm"
)

const (
	settingDERPMapKey         = "derpmap_token"
	settingOmitDefaultRegions = "omit_default_regions"
)

func Register(g *echo.Group, e *echo.Echo, db *gorm.DB, adminToken string) {
	load := func() (wire.SettingsView, error) {
		token, err := storage.GetSetting(db, settingDERPMapKey)
		if err != nil {
			return wire.SettingsView{}, err
		}

		omit, err := storage.GetSetting(db, settingOmitDefaultRegions)
		if err != nil {
			return wire.SettingsView{}, err
		}

		return wire.SettingsView{DERPMapToken: token, OmitDefaultRegions: omit != "false"}, nil
	}

	g.GET("/settings", func(c *echo.Context) error {
		s, err := load()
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

		err := db.Transaction(func(tx *gorm.DB) error {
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

		s, err := load()
		if err != nil {
			return err
		}

		return c.JSON(http.StatusOK, s)
	})
	serveMap := func(c *echo.Context) error {
		s, err := load()
		if err != nil {
			return err
		}

		if s.DERPMapToken != "" && !common.MatchToken(c.QueryParam("token"), s.DERPMapToken) && !common.MatchToken(common.Bearer(c.Request()), s.DERPMapToken, adminToken) {
			return httpx.ErrUnauthorized
		}

		if format := c.QueryParam("format"); format != "" && format != "tailscale" {
			return httpx.Invalid("unsupported DERP map format")
		}

		var workers []storage.Worker
		if err := db.Where("enabled = ?", true).Order("region_id").Find(&workers).Error; err != nil {
			return err
		}

		body, err := derpmap.TailscalePolicy(workers, s.OmitDefaultRegions)
		if err != nil {
			return err
		}

		return c.Blob(http.StatusOK, "application/json", body)
	}
	g.GET("/derpmap", serveMap)
	e.GET("/derpmap/tailscale.json", serveMap)
}
