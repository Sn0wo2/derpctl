package apply

import (
	"cmp"
	"fmt"
	"net/netip"
	"net/url"
	"strings"
	"time"

	"github.com/Sn0wo2/derpctl/internal/store"
	"github.com/Sn0wo2/derpctl/internal/utils"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/labstack/echo/v5"
	"github.com/samber/lo"
	"gorm.io/gorm"
)

const minRegionID = 900

var (
	LimitColumns  = []string{"quota_bytes", "quota_mode", "quota_reset", "quota_reset_day", "rate_up_bps", "rate_down_bps"}
	WorkerColumns = []string{
		"name", "enabled", "api_url", "api_token", "region_id", "region_code", "region_name", "host_name", "ipv4", "ipv6",
		"stun_port", "derp_port", "stun_only", "can_port_80", "cert_name", "insecure_for_tests",
		"relay_enabled", "relay_port", "relay_control_url", "relay_hostname", "relay_tags", "relay_static",
	}
)

func Limits(in wire.LimitsInput, l *store.Limits, u *store.Usage) error {
	before := *l
	l.QuotaBytes = lo.FromPtrOr(in.QuotaBytes, l.QuotaBytes)
	l.QuotaMode = lo.FromPtrOr(in.QuotaMode, l.QuotaMode)
	l.QuotaReset = lo.FromPtrOr(in.QuotaReset, l.QuotaReset)
	l.QuotaResetDay = lo.FromPtrOr(in.QuotaResetDay, l.QuotaResetDay)
	l.RateUpBps = lo.FromPtrOr(in.RateUpBps, l.RateUpBps)
	l.RateDownBps = lo.FromPtrOr(in.RateDownBps, l.RateDownBps)

	*l = l.WithDefaults()
	switch {
	case l.QuotaBytes < 0:
		return utils.HTTP{}.Invalid("quota_bytes must be >= 0")
	case l.RateUpBps < 0 || l.RateDownBps < 0:
		return utils.HTTP{}.Invalid("rate_up_bps and rate_down_bps must be >= 0")
	}

	switch l.QuotaMode {
	case store.QuotaTotal, store.QuotaUp, store.QuotaDown:
	default:
		return utils.HTTP{}.Invalid("quota_mode must be total, up or down")
	}

	switch l.QuotaReset {
	case store.ResetNone, store.ResetDaily:
		l.QuotaResetDay = 0
	case store.ResetWeekly:
		if l.QuotaResetDay < 0 || l.QuotaResetDay > 6 {
			return utils.HTTP{}.Invalid("quota_reset_day must be 0-6 (Sunday = 0) for weekly resets")
		}
	case store.ResetMonthly:
		if l.QuotaResetDay < 1 || l.QuotaResetDay > 31 {
			return utils.HTTP{}.Invalid("quota_reset_day must be 1-31 for monthly resets")
		}
	default:
		return utils.HTTP{}.Invalid("quota_reset must be none, daily, weekly or monthly")
	}

	if u != nil && (l.QuotaReset != before.QuotaReset || l.QuotaResetDay != before.QuotaResetDay) {
		u.QuotaPeriodStart = store.PeriodStart(l.QuotaReset, l.QuotaResetDay, time.Now())
	}

	return nil
}

func User(in *wire.UserInput, tx *gorm.DB, u *store.User) error {
	u.Name = lo.FromPtrOr(in.Name, u.Name)
	u.Note = lo.FromPtrOr(in.Note, u.Note)

	u.Name = strings.TrimSpace(u.Name)
	if u.Name == "" {
		return utils.HTTP{}.Invalid("name is required")
	}

	if in.GroupID.IsSpecified() {
		var id *uint

		if !in.GroupID.IsNull() {
			v, err := in.GroupID.Get()
			if err != nil {
				return err
			}

			id = &v
		}

		if err := (utils.CRUD{}).Require[store.Group](tx, id, "group_id"); err != nil {
			return err
		}

		u.GroupID = id
	}

	if in.ExpiresAt.IsSpecified() {
		if in.ExpiresAt.IsNull() {
			u.ExpiresAt = nil
		} else {
			t, err := in.ExpiresAt.Get()
			if err != nil {
				return err
			}

			utc := t.UTC()
			u.ExpiresAt = &utc
		}
	}

	return Limits(in.LimitsInput, &u.Limits, &u.Usage)
}

func Device(in *wire.DeviceInput, tx *gorm.DB, d *store.Device) error {
	if in.NodeKey != nil {
		key, err := store.NormalizeNodeKey(*in.NodeKey)
		if err != nil {
			return utils.HTTP{}.Invalid("invalid node_key: %v", err)
		}

		if key != d.NodeKey {
			if d.Source != store.SourceManual {
				return utils.HTTP{}.Invalid("node_key can only be changed for manual devices")
			}

			if err := (utils.CRUD{}).Free(tx, &store.Device{}, d.ID, "node_key", key, "node_key"); err != nil {
				return err
			}

			d.NodeKey = key
		}
	}

	if d.NodeKey == "" {
		return utils.HTTP{}.Invalid("node_key is required")
	}

	if in.UserID.IsSpecified() {
		var id *uint

		if !in.UserID.IsNull() {
			v, err := in.UserID.Get()
			if err != nil {
				return err
			}

			id = &v
		}

		if err := (utils.CRUD{}).Require[store.User](tx, id, "user_id"); err != nil {
			return err
		}

		d.UserID = id
	}

	d.Name = lo.FromPtrOr(in.Name, d.Name)
	d.Note = lo.FromPtrOr(in.Note, d.Note)
	d.Name = strings.TrimSpace(d.Name)

	if in.ExpiresAt.IsSpecified() {
		if in.ExpiresAt.IsNull() {
			d.ExpiresAt = nil
		} else {
			t, err := in.ExpiresAt.Get()
			if err != nil {
				return err
			}

			utc := t.UTC()
			d.ExpiresAt = &utc
		}
	}

	return Limits(in.LimitsInput, &d.Limits, &d.Usage)
}

func Group(in *wire.GroupInput, tx *gorm.DB, g *store.Group) error {
	g.Name = lo.FromPtrOr(in.Name, g.Name)
	g.Note = lo.FromPtrOr(in.Note, g.Note)

	g.Name = strings.TrimSpace(g.Name)
	if g.Name == "" {
		return utils.HTTP{}.Invalid("name is required")
	}

	return (utils.CRUD{}).Free(tx, &store.Group{}, g.ID, "name", g.Name, "group name")
}

func Worker(in *wire.WorkerInput, tx *gorm.DB, w *store.Worker) error {
	w.Name = lo.FromPtrOr(in.Name, w.Name)
	w.Enabled = lo.FromPtrOr(in.Enabled, w.Enabled)
	w.APIURL = lo.FromPtrOr(in.APIURL, w.APIURL)
	w.APIToken = lo.FromPtrOr(in.APIToken, w.APIToken)
	w.RegionID = lo.FromPtrOr(in.RegionID, w.RegionID)
	w.RegionCode = lo.FromPtrOr(in.RegionCode, w.RegionCode)
	w.RegionName = lo.FromPtrOr(in.RegionName, w.RegionName)
	w.HostName = lo.FromPtrOr(in.HostName, w.HostName)
	w.IPv4 = lo.FromPtrOr(in.IPv4, w.IPv4)
	w.IPv6 = lo.FromPtrOr(in.IPv6, w.IPv6)
	w.STUNPort = lo.FromPtrOr(in.STUNPort, w.STUNPort)
	w.DERPPort = lo.FromPtrOr(in.DERPPort, w.DERPPort)
	w.STUNOnly = lo.FromPtrOr(in.STUNOnly, w.STUNOnly)
	w.CanPort80 = lo.FromPtrOr(in.CanPort80, w.CanPort80)
	w.CertName = lo.FromPtrOr(in.CertName, w.CertName)
	w.InsecureForTests = lo.FromPtrOr(in.InsecureForTests, w.InsecureForTests)
	w.RelayEnabled = lo.FromPtrOr(in.RelayEnabled, w.RelayEnabled)
	w.RelayPort = lo.FromPtrOr(in.RelayPort, w.RelayPort)
	w.RelayControlURL = lo.FromPtrOr(in.RelayControlURL, w.RelayControlURL)
	w.RelayHostname = lo.FromPtrOr(in.RelayHostname, w.RelayHostname)
	w.RelayTags = lo.FromPtrOr(in.RelayTags, w.RelayTags)
	w.RelayStatic = lo.FromPtrOr(in.RelayStatic, w.RelayStatic)

	return PrepareWorker(tx, w)
}

func PrepareWorker(tx *gorm.DB, w *store.Worker) error {
	for _, field := range []*string{&w.Name, &w.HostName, &w.IPv4, &w.IPv6, &w.RegionCode, &w.RegionName, &w.CertName, &w.APIURL, &w.APIToken, &w.RelayControlURL, &w.RelayHostname} {
		*field = strings.TrimSpace(*field)
	}

	trim := func(in []string) []string {
		if in == nil {
			return nil
		}

		return lo.Compact(lo.Map(in, func(s string, _ int) string { return strings.TrimSpace(s) }))
	}

	w.RelayTags, w.RelayStatic = trim(w.RelayTags), trim(w.RelayStatic)
	if w.ID == 0 && w.RegionID == 0 {
		var used []int
		if err := tx.Model(&store.Worker{}).Where("region_id >= ?", minRegionID).Order("region_id").Pluck("region_id", &used).Error; err != nil {
			return err
		}

		next := minRegionID
		for _, id := range used {
			if id == next {
				next++
			}
		}

		w.RegionID = next
	}

	switch {
	case w.Name == "":
		return utils.HTTP{}.Invalid("name is required")
	case !(utils.Net{}).ValidHost(w.HostName):
		return utils.HTTP{}.Invalid("hostname is required and must be a bare DNS name or IP address, without a port")
	case w.RegionID < minRegionID:
		return utils.HTTP{}.Invalid("region_id must be >= %d", minRegionID)
	case !(utils.Net{}).ValidIP(w.IPv4, netip.Addr.Is4):
		return utils.HTTP{}.Invalid(`ipv4 must be an IPv4 address or "none"`)
	case !(utils.Net{}).ValidIP(w.IPv6, netip.Addr.Is6):
		return utils.HTTP{}.Invalid(`ipv6 must be an IPv6 address or "none"`)
	case w.STUNPort < -1 || w.STUNPort > 65535:
		return utils.HTTP{}.Invalid("stun_port must be -1 (disabled), 0 (default 3478) or a port number")
	case w.DERPPort < 0 || w.DERPPort > 65535:
		return utils.HTTP{}.Invalid("derp_port must be 0 (default 443) or a port number")
	case w.RelayPort < 0 || w.RelayPort > 65535:
		return utils.HTTP{}.Invalid("relay_port must be 0 (random) or a port number")
	case !(utils.Net{}).ValidAPIURL(w.APIURL):
		return utils.HTTP{}.Invalid("api_url must be an http(s) URL or unix:/path")
	}

	for _, s := range w.RelayStatic {
		if _, err := netip.ParseAddrPort(s); err != nil {
			return utils.HTTP{}.Invalid("invalid relay_static_endpoints entry %q: %v", s, err)
		}
	}

	if w.RelayControlURL != "" {
		u, err := url.Parse(w.RelayControlURL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return utils.HTTP{}.Invalid("relay_control_url must be an http(s) URL")
		}
	}

	w.RegionCode = cmp.Or(w.RegionCode, fmt.Sprintf("derpctl-%d", w.RegionID))
	if err := (utils.CRUD{}).Free(tx, &store.Worker{}, w.ID, "name", w.Name, "worker name"); err != nil {
		return err
	}

	return (utils.CRUD{}).Free(tx, &store.Worker{}, w.ID, "region_id", w.RegionID, "region_id")
}

func Act[T any](db *gorm.DB, c *echo.Context, action string) error {
	id, err := (utils.CRUD{}).ID(c)
	if err != nil {
		return err
	}

	var in wire.AccountInput
	if err := (utils.HTTP{}).Bind(c, &in); err != nil {
		return err
	}

	update := func(tx *gorm.DB, values map[string]any) error {
		res := tx.Model(new(T)).Where("id = ?", id).Updates(values)
		switch {
		case res.Error != nil:
			return res.Error
		case res.RowsAffected == 0:
			return utils.HTTP{}.NotFound()
		}

		return nil
	}

	return db.Transaction(func(tx *gorm.DB) error {
		switch action {
		case "ban":
			return update(tx, map[string]any{"banned": true, "ban_reason": in.Reason})
		case "unban":
			return update(tx, map[string]any{"banned": false, "ban_reason": ""})
		case "kick":
			return update(tx, map[string]any{"kick_seq": gorm.Expr("kick_seq + 1")})
		case "reset-quota":
			var l store.Limits
			if err := tx.Model(new(T)).Select("quota_reset", "quota_reset_day").Where("id = ?", id).Take(&l).Error; err != nil {
				return err
			}

			now := time.Now().UTC()

			return update(tx, map[string]any{
				"quota_used_up":      0,
				"quota_used_down":    0,
				"quota_period_start": cmp.Or(store.PeriodStart(l.QuotaReset, l.QuotaResetDay, now), now),
			})
		}

		return utils.HTTP{}.Internal()
	})
}
