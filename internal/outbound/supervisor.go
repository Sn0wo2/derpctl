package outbound

import (
	"context"
	"encoding/json"
	"fmt"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Sn0wo2/caelum"
	"github.com/cenkalti/backoff/v5"
	"github.com/veynu/nodus"
	"tailscale.com/envknob"
	"tailscale.com/ipn"
	"tailscale.com/tsnet"
	"tailscale.com/util/set"

	"github.com/Sn0wo2/udprelay"
)

type RelayConfig struct {
	UserID       uint             `json:"user_id"`
	ClientID     string           `json:"client_id"`
	ClientSecret string           `json:"client_secret"`
	Name         string           `json:"name"`
	AuthKey      string           `json:"auth_key"`
	ControlURL   string           `json:"control_url"`
	Hostname     string           `json:"hostname"`
	Port         uint16           `json:"port"`
	Tags         []string         `json:"tags"`
	StaticAddrs  []netip.AddrPort `json:"static_endpoints"`
}

func LoadRelays(configPath, dataDir string) ([]RelayConfig, error) {
	if configPath == "" {
		return nil, nil
	}

	data, err := os.ReadFile(configPath) //nolint:gosec
	if err != nil {
		return nil, fmt.Errorf("read relay config: %w", err)
	}

	var relays []RelayConfig
	if err := json.Unmarshal(data, &relays); err != nil {
		return nil, fmt.Errorf("parse relay config %s: %w", configPath, err)
	}

	seen := make(set.Set[string], len(relays))

	users := set.Set[uint]{}
	clients := set.Set[string]{}

	for i := range relays {
		rc := &relays[i]
		if rc.ClientSecret != "" || rc.ClientID != "" {
			if rc.UserID == 0 || rc.ClientID == "" || !strings.HasPrefix(rc.ClientSecret, "tskey-client-") || strings.ContainsAny(rc.ClientSecret, "?&#") || rc.AuthKey != "" || rc.ControlURL != "" || users.Contains(rc.UserID) || clients.Contains(rc.ClientID) {
				return nil, fmt.Errorf("invalid or duplicate OAuth binding for relay %q", rc.Name)
			}

			users.Add(rc.UserID)
			clients.Add(rc.ClientID)

			if len(rc.Tags) == 0 {
				rc.Tags = []string{"tag:relay"}
			}

			rc.AuthKey = rc.ClientSecret + "?ephemeral=false&preauthorized=true"
		}

		if rc.Name == "" || rc.Name == "." || rc.Name == ".." || strings.ContainsAny(rc.Name, `/\`) {
			return nil, fmt.Errorf("relay name %q must be a single path segment", rc.Name)
		}

		if rc.ControlURL != "" {
			u, err := url.Parse(rc.ControlURL)
			if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.Fragment != "" {
				return nil, fmt.Errorf("relay %q: control_url must be an http(s) URL", rc.Name)
			}
		}

		if rc.AuthKey == "" && dataDir != "" {
			state := filepath.Join(dataDir, "relay", rc.Name, "tailscaled.state")
			if _, err := os.Stat(state); err != nil {
				return nil, fmt.Errorf("relay %q: auth_key is required on first start (no %s)", rc.Name, state)
			}
		}

		for _, addr := range rc.StaticAddrs {
			if !addr.IsValid() || addr.Port() == 0 || addr.Addr().IsUnspecified() {
				return nil, fmt.Errorf("relay %q: invalid static endpoint", rc.Name)
			}
		}

		if seen.Contains(rc.Name) {
			return nil, fmt.Errorf("relay name %q is duplicated", rc.Name)
		}

		seen.Add(rc.Name)
	}

	if len(relays) > 0 && dataDir != "" {
		envknob.SetNoLogsNoSupport()
	}

	return relays, nil
}

func StartRelays(app *nodus.Context, dataDir string, configs []RelayConfig, gate func(uint) udprelay.Gate) error {
	for _, rc := range configs {
		if err := app.Go(func(ctx context.Context) error {
			dir := filepath.Join(dataDir, "relay", rc.Name)
			delay := backoff.ExponentialBackOff{InitialInterval: time.Second, Multiplier: 2, MaxInterval: 5 * time.Minute}

			_, err := backoff.Retry(ctx, func() (struct{}, error) {
				start := time.Now()
				err := rc.Serve(ctx, dir, gate(rc.UserID))

				if time.Since(start) > time.Minute {
					delay.Reset()
				}

				return struct{}{}, err
			}, backoff.WithBackOff(&delay), backoff.WithMaxElapsedTime(0), backoff.WithNotify(func(err error, _ time.Duration) {
				_ = caelum.Error("relay failed", caelum.String("relay", rc.Name), caelum.Err(err))
			}))
			if ctx.Err() != nil {
				return nil //nolint:nilerr
			}

			return err
		}); err != nil {
			return err
		}
	}

	return nil
}

func (rc RelayConfig) Serve(ctx context.Context, dir string, gate udprelay.Gate) error {
	srv := &tsnet.Server{
		Dir:           dir,
		Hostname:      rc.Hostname,
		AuthKey:       rc.AuthKey,
		ControlURL:    rc.ControlURL,
		AdvertiseTags: rc.Tags,
		Logf: func(format string, args ...any) {
			_ = caelum.Log(caelum.LevelDebug, "relay "+rc.Name+": "+fmt.Sprintf(format, args...))
		},
		UserLogf: func(format string, args ...any) {
			_ = caelum.Log(caelum.LevelInfo, "relay "+rc.Name+": "+fmt.Sprintf(format, args...))
		},
	}
	defer func() { _ = srv.Close() }()

	if _, err := srv.Up(ctx); err != nil {
		return err
	}

	lc, err := srv.LocalClient()
	if err != nil {
		return err
	}

	if err := udprelay.Attach(srv.Sys(), gate); err != nil {
		return err
	}

	_, err = lc.EditPrefs(ctx, &ipn.MaskedPrefs{
		RelayServerPortSet:            true,
		RelayServerStaticEndpointsSet: true,
		RelayServerPort:               &rc.Port,
		RelayServerStaticEndpoints:    rc.StaticAddrs,
	})
	if err != nil {
		return fmt.Errorf("enable relay server: %w", err)
	}

	status, err := lc.DebugPeerRelaySessions(ctx)
	if err != nil {
		return fmt.Errorf("check relay server: %w", err)
	}

	if status.UDPPort == nil {
		return fmt.Errorf("relay not listening on UDP port %d, check port availability and tailnet policy", rc.Port)
	}

	_ = caelum.Info("peer relay enabled", caelum.String("relay", rc.Name), caelum.Int("udp_port", int(*status.UDPPort)))

	<-ctx.Done()

	return nil
}
