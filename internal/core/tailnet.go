package core

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/Sn0wo2/caelum"
	"github.com/Sn0wo2/derpctl/internal/common"
	"github.com/Sn0wo2/derpctl/internal/storage"
	"github.com/Sn0wo2/derpctl/internal/transport"
	"github.com/veynu/nodus"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/clientcredentials"
	"gorm.io/gorm"
	"tailscale.com/client/tailscale/v2"
)

func (m *Manager) SyncTailnets(app *nodus.Context) error {
	var owners []uint

	for _, rc := range m.cfg.Relays {
		if rc.ClientSecret != "" {
			owners = append(owners, rc.UserID)
		}
	}

	stale := m.db.Model(&storage.Device{}).Where("o_auth_node <> '' AND active = ?", true)
	if len(owners) > 0 {
		stale = stale.Where("user_id IS NULL OR user_id NOT IN ?", owners)
	}

	if err := stale.Update("active", false).Error; err != nil {
		return err
	}

	for _, rc := range m.cfg.Relays {
		if rc.ClientSecret == "" {
			continue
		}

		if err := m.db.Select("id").First(&storage.User{}, rc.UserID).Error; err != nil {
			return fmt.Errorf("relay %q user %d: %w", rc.Name, rc.UserID, err)
		}

		if err := app.Go(func(ctx context.Context) error {
			//nolint:gosec
			cfg := clientcredentials.Config{ClientID: rc.ClientID, ClientSecret: rc.ClientSecret, TokenURL: "https://api.tailscale.com/api/v2/oauth/token"}
			client := cfg.Client(context.WithValue(ctx, oauth2.HTTPClient, &http.Client{Timeout: 15 * time.Second}))
			client.Timeout = 30 * time.Second
			base := client.Transport
			client.Transport = transport.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
				resp, err := base.RoundTrip(req)
				if err != nil {
					return nil, err
				}

				if resp.StatusCode != http.StatusOK {
					_ = resp.Body.Close()

					return nil, fmt.Errorf("tailscale devices HTTP %d", resp.StatusCode)
				}

				resp.Body = http.MaxBytesReader(nil, resp.Body, (16<<20)-1)

				return resp, nil
			})

			api := &tailscale.Client{HTTP: client}
			defer client.CloseIdleConnections()

			tick := time.NewTicker(time.Minute)
			defer tick.Stop()

			for {
				if err := m.SyncDevices(ctx, api, rc.UserID); err != nil && ctx.Err() == nil {
					_ = caelum.Error("tailnet sync", caelum.String("relay", rc.Name), caelum.Err(err))
				}

				select {
				case <-ctx.Done():
					return nil
				case <-tick.C:
				}
			}
		}); err != nil {
			return err
		}
	}

	return nil
}

func (m *Manager) SyncDevices(ctx context.Context, client *tailscale.Client, userID uint) error {
	devices, err := client.Devices().List(ctx, tailscale.WithFields(tailscale.IncludeFieldsAll))
	if err != nil {
		return errors.New("tailscale OAuth or device request failed")
	}

	if devices == nil {
		return errors.New("invalid Tailscale device list")
	}

	now := time.Now().UTC()

	next := make(map[string]storage.Device, len(devices))
	for i := range devices {
		n := &devices[i]
		if n.NodeID == "" && n.ID == "" && n.NodeKey == "" {
			return errors.New("missing Tailscale device")
		}

		if !n.Authorized || n.IsExternal || n.TailnetLockError != "" {
			continue
		}

		until := now.Add(10 * time.Minute)

		if !n.KeyExpiryDisabled {
			expires := n.Expires.Time
			if expires.IsZero() {
				return errors.New("invalid node expiry")
			}

			if !expires.After(now) {
				continue
			}

			if expires.Before(until) {
				until = expires
			}
		}

		k, err := common.NormalizeNodeKey(n.NodeKey)
		if err != nil || n.NodeID == "" || next[n.NodeID].NodeKey != "" {
			return errors.New("invalid Tailscale node identity")
		}

		next[n.NodeID] = storage.Device{UserID: &userID, Name: n.Hostname, NodeKey: k, OAuthNode: n.NodeID, OAuthUntil: &until, Source: "tailscale", Active: true, Limits: storage.Limits{}.WithDefaults()}
	}

	err = m.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Select("id").First(&storage.User{}, userID).Error; err != nil {
			return err
		}

		var old []storage.Device
		if err := tx.Where("user_id = ? AND o_auth_node <> ''", userID).Find(&old).Error; err != nil {
			return err
		}

		for _, d := range old {
			n, ok := next[d.OAuthNode]
			if !ok {
				if d.Active {
					if err := tx.Model(&d).Update("active", false).Error; err != nil {
						return err
					}
				}

				continue
			}

			delete(next, d.OAuthNode)

			if d.Active && d.NodeKey == n.NodeKey && d.Name == n.Name && d.OAuthUntil != nil && !d.OAuthUntil.After(*n.OAuthUntil) && (d.OAuthUntil.Equal(*n.OAuthUntil) || d.OAuthUntil.After(now.Add(8*time.Minute))) {
				continue
			}

			if err := tx.Model(&d).Select("name", "node_key", "active", "o_auth_until").Updates(&n).Error; err != nil {
				return err
			}
		}

		for _, n := range next {
			if err := tx.Create(&n).Error; err != nil {
				return err
			}
		}

		return nil
	})
	if err == nil {
		m.engine.Changed()
	}

	return err
}
