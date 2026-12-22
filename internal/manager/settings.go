package manager

import (
	"cmp"
	"net/http"
	"strconv"

	"gorm.io/gorm"
	"tailscale.com/tailcfg"

	"github.com/Sn0wo2/derpctl/internal/derpmap"
	"github.com/Sn0wo2/derpctl/internal/store"
)

const (
	settingDERPMapToken       = "derpmap_token" //nolint:gosec // setting name, not a credential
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

type settingsView struct {
	DERPMapToken       string `json:"derpmap_token"`
	OmitDefaultRegions bool   `json:"omit_default_regions"`
}

func (m *Manager) loadSettings() (settingsView, error) {
	token, err := store.GetSetting(m.db, settingDERPMapToken)
	if err != nil {
		return settingsView{}, err
	}

	omit, err := store.GetSetting(m.db, settingOmitDefaultRegions)
	if err != nil {
		return settingsView{}, err
	}

	return settingsView{DERPMapToken: token, OmitDefaultRegions: omit != "false"}, nil
}

func (m *Manager) getSettings(w http.ResponseWriter, _ *http.Request) error {
	settings, err := m.loadSettings()
	if err != nil {
		return err
	}

	writeJSON(w, http.StatusOK, settings)

	return nil
}

func (m *Manager) putSettings(w http.ResponseWriter, r *http.Request) error {
	var in struct {
		DERPMapToken       *string `json:"derpmap_token"`
		OmitDefaultRegions *bool   `json:"omit_default_regions"`
	}

	if err := decode(w, r, &in); err != nil {
		return err
	}

	err := m.db.Transaction(func(tx *gorm.DB) error {
		if in.DERPMapToken != nil {
			if err := store.SetSetting(tx, settingDERPMapToken, *in.DERPMapToken); err != nil {
				return err
			}
		}

		if in.OmitDefaultRegions != nil {
			return store.SetSetting(tx, settingOmitDefaultRegions, strconv.FormatBool(*in.OmitDefaultRegions))
		}

		return nil
	})
	if err != nil {
		return err
	}

	return m.getSettings(w, r)
}

func (m *Manager) writeDERPMap(w http.ResponseWriter, format string, omitDefaults bool) error {
	var workers []store.Worker
	if err := m.db.Where("enabled = ?", true).Order("region_id").Find(&workers).Error; err != nil {
		return err
	}

	f := derpFormats[format]

	body, err := f.render(derpmap.Build(workers, omitDefaults))
	if err != nil {
		return err
	}

	w.Header().Set("Content-Type", f.contentType)
	_, _ = w.Write(body)

	return nil
}

func (m *Manager) getDERPMap(w http.ResponseWriter, r *http.Request) error {
	format := cmp.Or(r.URL.Query().Get("format"), "tailscale")
	if _, ok := derpFormats[format]; !ok {
		return invalid("format must be tailscale, headscale or headscale-yaml")
	}

	settings, err := m.loadSettings()
	if err != nil {
		return err
	}

	return m.writeDERPMap(w, format, settings.OmitDefaultRegions)
}

func (m *Manager) derpmapHandler() http.Handler {
	rt := router{http.NewServeMux()}

	for file, format := range map[string]string{
		"tailscale.json": "tailscale",
		"headscale.json": "headscale",
		"headscale.yaml": "headscale-yaml",
	} {
		rt.handle("GET /derpmap/"+file, func(w http.ResponseWriter, r *http.Request) error {
			settings, err := m.loadSettings()
			if err != nil {
				return err
			}

			if token := settings.DERPMapToken; token != "" {
				bearer := bearerToken(r)
				if !tokenMatches(r.URL.Query().Get("token"), token) && !tokenMatches(bearer, token, m.adminToken) {
					return errUnauthorized
				}
			}

			return m.writeDERPMap(w, format, settings.OmitDefaultRegions)
		})
	}

	return rt
}
