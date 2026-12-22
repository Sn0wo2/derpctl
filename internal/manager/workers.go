package manager

import (
	"cmp"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/Sn0wo2/derpctl/internal/netx"
	"github.com/Sn0wo2/derpctl/internal/store"
	"github.com/Sn0wo2/derpctl/internal/wire"
)

const minRegionID = 900

var workerColumns = []string{
	"name", "enabled", "api_url", "api_token", "region_id", "region_code", "region_name", "host_name", "ipv4", "ipv6",
	"stun_port", "derp_port", "stun_only", "can_port80", "cert_name", "insecure_for_tests",
	"relay_enabled", "relay_port", "relay_control_url", "relay_hostname", "relay_tags", "relay_static",
}

type workerInput struct {
	Name             *string   `json:"name"`
	Enabled          *bool     `json:"enabled"`
	APIURL           *string   `json:"api_url"`
	APIToken         *string   `json:"api_token"`
	RegionID         *int      `json:"region_id"`
	RegionCode       *string   `json:"region_code"`
	RegionName       *string   `json:"region_name"`
	HostName         *string   `json:"hostname"`
	IPv4             *string   `json:"ipv4"`
	IPv6             *string   `json:"ipv6"`
	STUNPort         *int      `json:"stun_port"`
	DERPPort         *int      `json:"derp_port"`
	STUNOnly         *bool     `json:"stun_only"`
	CanPort80        *bool     `json:"can_port_80"`
	CertName         *string   `json:"cert_name"`
	InsecureForTests *bool     `json:"insecure_for_tests"`
	RelayEnabled     *bool     `json:"relay_enabled"`
	RelayPort        *int      `json:"relay_port"`
	RelayControlURL  *string   `json:"relay_control_url"`
	RelayHostname    *string   `json:"relay_hostname"`
	RelayTags        *[]string `json:"relay_tags"`
	RelayStatic      *[]string `json:"relay_static_endpoints"`
}

func (in *workerInput) apply(tx *gorm.DB, w *store.Worker) error {
	assign(&w.Name, in.Name)
	assign(&w.Enabled, in.Enabled)
	assign(&w.APIURL, in.APIURL)
	assign(&w.APIToken, in.APIToken)
	assign(&w.RegionID, in.RegionID)
	assign(&w.RegionCode, in.RegionCode)
	assign(&w.RegionName, in.RegionName)
	assign(&w.HostName, in.HostName)
	assign(&w.IPv4, in.IPv4)
	assign(&w.IPv6, in.IPv6)
	assign(&w.STUNPort, in.STUNPort)
	assign(&w.DERPPort, in.DERPPort)
	assign(&w.STUNOnly, in.STUNOnly)
	assign(&w.CanPort80, in.CanPort80)
	assign(&w.CertName, in.CertName)
	assign(&w.InsecureForTests, in.InsecureForTests)
	assign(&w.RelayEnabled, in.RelayEnabled)
	assign(&w.RelayPort, in.RelayPort)
	assign(&w.RelayControlURL, in.RelayControlURL)
	assign(&w.RelayHostname, in.RelayHostname)
	assign(&w.RelayTags, in.RelayTags)
	assign(&w.RelayStatic, in.RelayStatic)

	return prepareWorker(tx, w)
}

type workerView struct {
	store.Worker
	Online      bool `json:"online"`
	Connections int  `json:"connections"`
	HasAPIToken bool `json:"has_api_token"`
}

func (m *Manager) workerViews(workers []store.Worker) ([]workerView, error) {
	live := countBy(m.hub.Live(), func(c wire.LiveConn) uint { return c.WorkerID })
	now := time.Now()
	views := make([]workerView, len(workers))

	for i, w := range workers {
		views[i] = workerView{Worker: w, Online: w.Online(now), Connections: live[w.ID], HasAPIToken: w.APIToken != ""}
	}

	return views, nil
}

func validHost(s string) bool {
	if _, err := netip.ParseAddr(s); err == nil {
		return true
	}

	if s == "" || len(s) > 253 {
		return false
	}

	for label := range strings.SplitSeq(strings.TrimSuffix(s, "."), ".") {
		if label == "" || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}

		for _, r := range label {
			if r != '-' && (r < '0' || r > '9') && (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') {
				return false
			}
		}
	}

	return true
}

func validAPIURL(s string) bool {
	if s == "" || netx.IsUnix(s) {
		return true
	}

	u, err := url.Parse(s)

	return err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Host != ""
}

func (m *Manager) createWorker(w http.ResponseWriter, r *http.Request) error {
	worker, err := insert(m, w, r, store.Worker{Enabled: true}, (*workerInput).apply)
	if err != nil {
		return err
	}

	views, err := m.workerViews([]store.Worker{worker})
	if err != nil {
		return err
	}

	writeJSON(w, http.StatusCreated, views[0])

	return nil
}

func deleteCursors(tx *gorm.DB, id uint) error {
	if err := tx.Where("worker_id = ?", id).Delete(&store.IngestCursor{}).Error; err != nil {
		return err
	}

	return tx.Where("worker_id = ?", id).Delete(&store.GroupWorker{}).Error
}

func (m *Manager) EnsureWorker(spec store.Worker) error {
	spec.Name = strings.TrimSpace(spec.Name)

	err := m.db.Transaction(func(tx *gorm.DB) error {
		var worker store.Worker

		err := tx.Where("name = ?", spec.Name).Take(&worker).Error
		created := errors.Is(err, gorm.ErrRecordNotFound)

		switch {
		case created:
			worker = spec
			worker.ID = 0
		case err != nil:
			return err
		default:
			worker.APIURL, worker.APIToken = spec.APIURL, spec.APIToken
			worker.HostName, worker.IPv4, worker.IPv6 = spec.HostName, spec.IPv4, spec.IPv6
			worker.CertName = spec.CertName
			worker.STUNPort, worker.DERPPort, worker.CanPort80 = spec.STUNPort, spec.DERPPort, spec.CanPort80
			worker.RelayEnabled, worker.RelayPort = spec.RelayEnabled, spec.RelayPort
			worker.RelayControlURL, worker.RelayHostname = spec.RelayControlURL, spec.RelayHostname
			worker.RelayTags, worker.RelayStatic = spec.RelayTags, spec.RelayStatic
			worker.RegionID = cmp.Or(spec.RegionID, worker.RegionID)
			worker.RegionCode = cmp.Or(spec.RegionCode, worker.RegionCode)
			worker.RegionName = cmp.Or(spec.RegionName, worker.RegionName)
		}

		worker.Enabled = true

		if err := prepareWorker(tx, &worker); err != nil {
			return err
		}

		if created {
			return tx.Create(&worker).Error
		}

		return tx.Model(&worker).Select(workerColumns).Updates(&worker).Error
	})
	if err != nil {
		return err
	}

	m.hub.Changed()

	return nil
}

func prepareWorker(tx *gorm.DB, w *store.Worker) error {
	for _, field := range []*string{&w.Name, &w.HostName, &w.IPv4, &w.IPv6, &w.RegionCode, &w.RegionName, &w.CertName, &w.APIURL, &w.APIToken, &w.RelayControlURL, &w.RelayHostname} {
		*field = strings.TrimSpace(*field)
	}

	w.RelayTags = trimList(w.RelayTags)
	w.RelayStatic = trimList(w.RelayStatic)

	if w.ID == 0 && w.RegionID == 0 {
		id, err := lowestFreeRegion(tx)
		if err != nil {
			return err
		}

		w.RegionID = id
	}

	switch {
	case w.Name == "":
		return invalid("name is required")
	case !validHost(w.HostName):
		return invalid("hostname is required and must be a bare DNS name or IP address, without a port")
	case w.RegionID < minRegionID:
		return invalid("region_id must be >= %d", minRegionID)
	case !validIP(w.IPv4, netip.Addr.Is4):
		return invalid(`ipv4 must be an IPv4 address or "none"`)
	case !validIP(w.IPv6, netip.Addr.Is6):
		return invalid(`ipv6 must be an IPv6 address or "none"`)
	case w.STUNPort < -1 || w.STUNPort > 65535:
		return invalid("stun_port must be -1 (disabled), 0 (default 3478) or a port number")
	case w.DERPPort < 0 || w.DERPPort > 65535:
		return invalid("derp_port must be 0 (default 443) or a port number")
	case w.RelayPort < 0 || w.RelayPort > 65535:
		return invalid("relay_port must be 0 (random) or a port number")
	case !validAPIURL(w.APIURL):
		return invalid("api_url must be an http(s) URL or unix:/path")
	}

	for _, s := range w.RelayStatic {
		if _, err := netip.ParseAddrPort(s); err != nil {
			return invalid("invalid relay_static_endpoints entry %q: %v", s, err)
		}
	}

	if w.RelayControlURL != "" {
		u, err := url.Parse(w.RelayControlURL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return invalid("relay_control_url must be an http(s) URL")
		}
	}

	w.RegionCode = cmp.Or(w.RegionCode, fmt.Sprintf("derpctl-%d", w.RegionID))

	if err := ensureFree(tx, &store.Worker{}, w.ID, "name", w.Name, "worker name"); err != nil {
		return err
	}

	return ensureFree(tx, &store.Worker{}, w.ID, "region_id", w.RegionID, "region_id")
}

func validIP(s string, wantVersion func(netip.Addr) bool) bool {
	if s == "" || s == "none" {
		return true
	}

	addr, err := netip.ParseAddr(s)

	return err == nil && wantVersion(addr)
}

func lowestFreeRegion(tx *gorm.DB) (int, error) {
	var used []int

	err := tx.Model(&store.Worker{}).Where("region_id >= ?", minRegionID).Order("region_id").Pluck("region_id", &used).Error
	if err != nil {
		return 0, err
	}

	next := minRegionID

	for _, id := range used {
		if id == next {
			next++
		}
	}

	return next, nil
}
