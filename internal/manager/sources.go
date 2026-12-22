package manager

import (
	"cmp"
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"

	"gorm.io/gorm"

	"github.com/Sn0wo2/derpctl/internal/store"
	"github.com/Sn0wo2/derpctl/internal/syncer"
)

var sourceColumns = []string{
	"name", "enabled", "base_url", "tailnet", "api_key", "client_id", "client_secret", "insecure_tls", "interval_sec",
	"default_quota_bytes", "default_quota_mode", "default_quota_reset", "default_quota_reset_day",
	"default_rate_up_bps", "default_rate_down_bps",
}

type sourceInput struct {
	Name          *string      `json:"name"`
	Type          *string      `json:"type"`
	Enabled       *bool        `json:"enabled"`
	BaseURL       *string      `json:"base_url"`
	Tailnet       *string      `json:"tailnet"`
	APIKey        *string      `json:"api_key"`
	ClientID      *string      `json:"client_id"`
	ClientSecret  *string      `json:"client_secret"`
	InsecureTLS   *bool        `json:"insecure_tls"`
	IntervalSec   *int         `json:"interval_sec"`
	DefaultLimits *limitsInput `json:"default_limits"`
}

func (in *sourceInput) apply(tx *gorm.DB, s *store.SyncSource) error {
	if in.Type != nil && s.Type != "" && *in.Type != s.Type {
		return invalid("type cannot be changed")
	}

	assign(&s.Type, in.Type)
	assign(&s.Name, in.Name)
	assign(&s.Enabled, in.Enabled)
	assign(&s.BaseURL, in.BaseURL)
	assign(&s.Tailnet, in.Tailnet)
	assign(&s.APIKey, in.APIKey)
	assign(&s.ClientID, in.ClientID)
	assign(&s.ClientSecret, in.ClientSecret)
	assign(&s.InsecureTLS, in.InsecureTLS)
	assign(&s.IntervalSec, in.IntervalSec)

	limits := cmp.Or(in.DefaultLimits, &limitsInput{})
	if err := limits.apply(&s.DefaultLimits, nil); err != nil {
		return err
	}

	if err := validateSource(s); err != nil {
		return err
	}

	return ensureFree(tx, &store.SyncSource{}, s.ID, "name", s.Name, "source name")
}

func validateSource(s *store.SyncSource) error {
	s.Name = strings.TrimSpace(s.Name)
	s.BaseURL = strings.TrimRight(strings.TrimSpace(s.BaseURL), "/")
	s.Tailnet = strings.TrimSpace(s.Tailnet)

	switch {
	case s.Name == "":
		return invalid("name is required")
	case s.IntervalSec < 0:
		return invalid("interval_sec must be >= 0")
	}

	switch s.Type {
	case store.SourceTailscale:
		s.BaseURL = cmp.Or(s.BaseURL, syncer.DefaultTailscaleURL)
		s.Tailnet = cmp.Or(s.Tailnet, syncer.DefaultTailnet)
	case store.SourceHeadscale:
		if s.BaseURL == "" || s.APIKey == "" {
			return invalid("headscale sources require base_url and api_key")
		}
	default:
		return invalid("type must be tailscale or headscale")
	}

	if u, err := url.Parse(s.BaseURL); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return invalid("base_url must be an http(s) URL")
	}

	return nil
}

type sourceView struct {
	store.SyncSource
	HasAPIKey bool `json:"has_api_key"`
	HasOAuth  bool `json:"has_oauth"`
}

func sourceViews(sources []store.SyncSource) ([]sourceView, error) {
	views := make([]sourceView, len(sources))
	for i, s := range sources {
		views[i] = sourceView{SyncSource: s, HasAPIKey: s.APIKey != "", HasOAuth: s.ClientID != "" && s.ClientSecret != ""}
	}

	return views, nil
}

func detachSource(tx *gorm.DB, id uint) error {
	detach := map[string]any{"source": store.SourceManual, "source_id": nil, "external_id": ""}

	if err := tx.Model(&store.User{}).Where("source_id = ?", id).Updates(detach).Error; err != nil {
		return err
	}

	return tx.Model(&store.Device{}).Where("source_id = ?", id).Updates(detach).Error
}

func (m *Manager) syncSource(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(r.Context(), m.cfg.ManualSyncTimeout)
	defer cancel()

	result, err := m.syncer.Run(ctx, id, true)

	switch {
	case errors.Is(err, gorm.ErrRecordNotFound):
		return errNotFound
	case errors.Is(err, context.DeadlineExceeded) && ctx.Err() != nil:
		return &apiError{http.StatusGatewayTimeout, "sync timed out after " + m.cfg.ManualSyncTimeout.String()}
	case errors.Is(err, context.DeadlineExceeded):
		return &apiError{http.StatusGatewayTimeout, err.Error()}
	case err != nil:
		return &apiError{http.StatusBadGateway, err.Error()}
	}

	writeJSON(w, http.StatusOK, result)

	return nil
}
