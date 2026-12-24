package apply

import (
	"cmp"
	"fmt"
	"net/netip"
	"net/url"
	"strings"
	"time"

	"github.com/Sn0wo2/derpctl/internal/common"
	"github.com/Sn0wo2/derpctl/internal/control/api/httpx"
	"github.com/Sn0wo2/derpctl/internal/storage"
	"github.com/Sn0wo2/derpctl/internal/transport"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/labstack/echo/v5"
	"gorm.io/gorm"
	"tailscale.com/util/dnsname"
)

const minRegionID = 900

var (
	LimitColumns  = []string{"quota_bytes", "quota_mode", "quota_reset", "quota_reset_day", "rate_up_bps", "rate_down_bps"}
	WorkerColumns = []string{
		"name", "enabled", "api_url", "api_token", "region_id", "region_code", "region_name", "host_name", "ipv4", "ipv6",
		"stun_port", "derp_port", "stun_only", "can_port_80", "cert_name", "insecure_for_tests",
	}
)

func Limits(in wire.LimitsInput, l *storage.Limits, u *storage.Usage) error {
	before := *l
	l.QuotaBytes = *cmp.Or(in.QuotaBytes, &l.QuotaBytes)
	l.QuotaMode = *cmp.Or(in.QuotaMode, &l.QuotaMode)
	l.QuotaReset = *cmp.Or(in.QuotaReset, &l.QuotaReset)
	l.QuotaResetDay = *cmp.Or(in.QuotaResetDay, &l.QuotaResetDay)
	l.RateUpBps = *cmp.Or(in.RateUpBps, &l.RateUpBps)
	l.RateDownBps = *cmp.Or(in.RateDownBps, &l.RateDownBps)

	*l = l.WithDefaults()
	switch {
	case l.QuotaBytes < 0:
		return httpx.Invalid("quota_bytes must be >= 0")
	case l.RateUpBps < 0 || l.RateDownBps < 0:
		return httpx.Invalid("rate_up_bps and rate_down_bps must be >= 0")
	}

	switch l.QuotaMode {
	case storage.QuotaTotal, storage.QuotaUp, storage.QuotaDown:
	default:
		return httpx.Invalid("quota_mode must be total, up or down")
	}

	switch l.QuotaReset {
	case storage.ResetNone, storage.ResetDaily:
		l.QuotaResetDay = 0
	case storage.ResetWeekly:
		if l.QuotaResetDay < 0 || l.QuotaResetDay > 6 {
			return httpx.Invalid("quota_reset_day must be 0-6 (Sunday = 0) for weekly resets")
		}
	case storage.ResetMonthly:
		if l.QuotaResetDay < 1 || l.QuotaResetDay > 31 {
			return httpx.Invalid("quota_reset_day must be 1-31 for monthly resets")
		}
	default:
		return httpx.Invalid("quota_reset must be none, daily, weekly or monthly")
	}

	if u != nil && (l.QuotaReset != before.QuotaReset || l.QuotaResetDay != before.QuotaResetDay) {
		u.QuotaPeriodStart = storage.PeriodStart(l.QuotaReset, l.QuotaResetDay, time.Now())
	}

	return nil
}

func User(in *wire.UserInput, tx *gorm.DB, u *storage.User) error {
	u.Name = strings.TrimSpace(*cmp.Or(in.Name, &u.Name))
	u.Note = *cmp.Or(in.Note, &u.Note)

	if u.Name == "" {
		return httpx.Invalid("name is required")
	}

	if in.GroupID.IsSpecified() {
		var id *uint

		if !in.GroupID.IsNull() {
			id = new(in.GroupID.MustGet())
		}

		if err := storage.Require[storage.Group](tx, id, "group_id"); err != nil {
			return err
		}

		u.GroupID = id
	}

	if in.ExpiresAt.IsSpecified() {
		if in.ExpiresAt.IsNull() {
			u.ExpiresAt = nil
		} else {
			u.ExpiresAt = new(in.ExpiresAt.MustGet().UTC())
		}
	}

	return Limits(in.LimitsInput, &u.Limits, &u.Usage)
}

func Device(in *wire.DeviceInput, tx *gorm.DB, d *storage.Device) error {
	if in.NodeKey != nil {
		key, err := common.NormalizeNodeKey(*in.NodeKey)
		if err != nil {
			return httpx.Invalid("invalid node_key: %v", err)
		}

		if key != d.NodeKey {
			if d.Source != storage.SourceManual {
				return httpx.Invalid("node_key can only be changed for manual devices")
			}

			if err := storage.Free(tx, &storage.Device{}, d.ID, "node_key", key, "node_key"); err != nil {
				return err
			}

			d.NodeKey = key
		}
	}

	if d.NodeKey == "" {
		return httpx.Invalid("node_key is required")
	}

	if in.UserID.IsSpecified() {
		if d.OAuthNode != "" {
			return httpx.Invalid("OAuth device owner is managed by relay configuration")
		}

		var id *uint

		if !in.UserID.IsNull() {
			id = new(in.UserID.MustGet())
		}

		if err := storage.Require[storage.User](tx, id, "user_id"); err != nil {
			return err
		}

		d.UserID = id
	}

	d.Name = strings.TrimSpace(*cmp.Or(in.Name, &d.Name))
	d.Note = *cmp.Or(in.Note, &d.Note)

	if in.ExpiresAt.IsSpecified() {
		if in.ExpiresAt.IsNull() {
			d.ExpiresAt = nil
		} else {
			d.ExpiresAt = new(in.ExpiresAt.MustGet().UTC())
		}
	}

	return Limits(in.LimitsInput, &d.Limits, &d.Usage)
}

func Group(in *wire.GroupInput, tx *gorm.DB, g *storage.Group) error {
	g.Name = strings.TrimSpace(*cmp.Or(in.Name, &g.Name))
	g.Note = *cmp.Or(in.Note, &g.Note)

	if g.Name == "" {
		return httpx.Invalid("name is required")
	}

	return storage.Free(tx, &storage.Group{}, g.ID, "name", g.Name, "group name")
}

func Worker(in *wire.WorkerInput, tx *gorm.DB, w *storage.Worker) error {
	w.Name = *cmp.Or(in.Name, &w.Name)
	w.Enabled = *cmp.Or(in.Enabled, &w.Enabled)
	w.APIURL = *cmp.Or(in.APIURL, &w.APIURL)
	w.APIToken = *cmp.Or(in.APIToken, &w.APIToken)
	w.RegionID = *cmp.Or(in.RegionID, &w.RegionID)
	w.RegionCode = *cmp.Or(in.RegionCode, &w.RegionCode)
	w.RegionName = *cmp.Or(in.RegionName, &w.RegionName)
	w.HostName = *cmp.Or(in.HostName, &w.HostName)
	w.IPv4 = *cmp.Or(in.IPv4, &w.IPv4)
	w.IPv6 = *cmp.Or(in.IPv6, &w.IPv6)
	w.STUNPort = *cmp.Or(in.STUNPort, &w.STUNPort)
	w.DERPPort = *cmp.Or(in.DERPPort, &w.DERPPort)
	w.STUNOnly = *cmp.Or(in.STUNOnly, &w.STUNOnly)
	w.CanPort80 = *cmp.Or(in.CanPort80, &w.CanPort80)
	w.CertName = *cmp.Or(in.CertName, &w.CertName)
	w.InsecureForTests = *cmp.Or(in.InsecureForTests, &w.InsecureForTests)

	return PrepareWorker(tx, w)
}

func PrepareWorker(tx *gorm.DB, w *storage.Worker) error {
	validIP := func(s string, wantVersion func(netip.Addr) bool) bool {
		if s == "" || s == "none" {
			return true
		}

		addr, err := netip.ParseAddr(s)

		return err == nil && wantVersion(addr)
	}

	for _, field := range []*string{&w.Name, &w.HostName, &w.IPv4, &w.IPv6, &w.RegionCode, &w.RegionName, &w.CertName, &w.APIURL, &w.APIToken} {
		*field = strings.TrimSpace(*field)
	}

	if w.ID == 0 && w.RegionID == 0 {
		var used []int
		if err := tx.Model(&storage.Worker{}).Where("region_id >= ?", minRegionID).Order("region_id").Pluck("region_id", &used).Error; err != nil {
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

	_, ipErr := netip.ParseAddr(w.HostName)
	apiURL, urlErr := url.Parse(w.APIURL)

	validHTTP := urlErr == nil && apiURL.Host != "" && (apiURL.Scheme == "http" || apiURL.Scheme == "https")
	switch {
	case w.Name == "":
		return httpx.Invalid("name is required")
	case ipErr != nil && (len(w.HostName) > 253 || strings.HasPrefix(w.HostName, ".") || dnsname.ValidHostname(w.HostName) != nil):
		return httpx.Invalid("hostname is required and must be a bare DNS name or IP address, without a port")
	case w.RegionID < minRegionID:
		return httpx.Invalid("region_id must be >= %d", minRegionID)
	case !validIP(w.IPv4, netip.Addr.Is4):
		return httpx.Invalid(`ipv4 must be an IPv4 address or "none"`)
	case !validIP(w.IPv6, netip.Addr.Is6):
		return httpx.Invalid(`ipv6 must be an IPv6 address or "none"`)
	case w.STUNPort < -1 || w.STUNPort > 65535:
		return httpx.Invalid("stun_port must be -1 (disabled), 0 (default 3478) or a port number")
	case w.DERPPort < 0 || w.DERPPort > 65535:
		return httpx.Invalid("derp_port must be 0 (default 443) or a port number")
	case w.APIURL != "" && transport.UnixPath(w.APIURL) == "" && !validHTTP:
		return httpx.Invalid("api_url must be an http(s) URL or unix:/path")
	}

	w.RegionCode = cmp.Or(w.RegionCode, fmt.Sprintf("derpctl-%d", w.RegionID))
	if err := storage.Free(tx, &storage.Worker{}, w.ID, "name", w.Name, "worker name"); err != nil {
		return err
	}

	return storage.Free(tx, &storage.Worker{}, w.ID, "region_id", w.RegionID, "region_id")
}

func Act[T any](db *gorm.DB, c *echo.Context, action string) error {
	id, err := httpx.ID(c)
	if err != nil {
		return err
	}

	var in wire.AccountInput
	if err := httpx.Bind(c, &in); err != nil {
		return err
	}

	update := func(tx *gorm.DB, values map[string]any) error {
		res := tx.Model(new(T)).Where("id = ?", id).Updates(values)
		switch {
		case res.Error != nil:
			return res.Error
		case res.RowsAffected == 0:
			return httpx.ErrNotFound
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
			var l storage.Limits
			if err := tx.Model(new(T)).Select("quota_reset", "quota_reset_day").Where("id = ?", id).Take(&l).Error; err != nil {
				return err
			}

			now := time.Now().UTC()

			return update(tx, map[string]any{
				"quota_used_up":      0,
				"quota_used_down":    0,
				"quota_period_start": cmp.Or(storage.PeriodStart(l.QuotaReset, l.QuotaResetDay, now), now),
			})
		}

		return httpx.ErrInternal
	})
}
