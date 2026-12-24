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
	"github.com/veynu/nodus"
	"tailscale.com/envknob"
	"tailscale.com/ipn"
	"tailscale.com/tsnet"

	"github.com/Sn0wo2/udprelay"
)

const maxRelayBackoff = 5 * time.Minute

type RelayConfig struct {
	UserID       uint     `json:"user_id"`
	ClientID     string   `json:"client_id"`
	ClientSecret string   `json:"client_secret"`
	Name         string   `json:"name"`
	AuthKey      string   `json:"auth_key"`
	ControlURL   string   `json:"control_url"`
	Hostname     string   `json:"hostname"`
	Port         uint16   `json:"port"`
	Tags         []string `json:"tags"`
	StaticAddrs  []string `json:"static_endpoints"`
}

type Relay struct {
	name   string
	srv    *tsnet.Server
	port   uint16
	static []netip.AddrPort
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

	seen := make(map[string]struct{}, len(relays))

	users := map[uint]bool{}
	clients := map[string]bool{}
	for i := range relays {
		rc := &relays[i]
		if rc.ClientSecret != "" || rc.ClientID != "" {
			if rc.UserID == 0 || rc.ClientID == "" || !strings.HasPrefix(rc.ClientSecret, "tskey-client-") || strings.ContainsAny(rc.ClientSecret, "?&#") || rc.AuthKey != "" || rc.ControlURL != "" || users[rc.UserID] || clients[rc.ClientID] {
				return nil, fmt.Errorf("invalid or duplicate OAuth binding for relay %q", rc.Name)
			}
			users[rc.UserID], clients[rc.ClientID] = true, true
			if len(rc.Tags) == 0 {
				rc.Tags = []string{"tag:relay"}
			}
			rc.AuthKey = rc.ClientSecret + "?ephemeral=false&preauthorized=true"
		}
		if err := rc.validate(dataDir); err != nil {
			return nil, err
		}

		if _, ok := seen[rc.Name]; ok {
			return nil, fmt.Errorf("relay name %q is duplicated", rc.Name)
		}

		seen[rc.Name] = struct{}{}

	}

	if len(relays) > 0 && dataDir != "" {
		envknob.SetNoLogsNoSupport()
	}

	return relays, nil
}

func (c RelayConfig) validate(dataDir string) error {
	if c.Name == "" || c.Name == "." || c.Name == ".." || strings.ContainsAny(c.Name, `/\`) {
		return fmt.Errorf("relay name %q must be a single path segment", c.Name)
	}

	if c.ControlURL != "" {
		u, err := url.Parse(c.ControlURL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return fmt.Errorf("relay %q: control_url must be an http(s) URL", c.Name)
		}
	}

	if c.AuthKey == "" && dataDir != "" {
		state := filepath.Join(dataDir, "relay", c.Name, "tailscaled.state")
		if _, err := os.Stat(state); err != nil {
			return fmt.Errorf("relay %q: auth_key is required on first start (no %s)", c.Name, state)
		}
	}

	if _, err := parseRelayStatic(c.StaticAddrs); err != nil {
		return fmt.Errorf("relay %q: %w", c.Name, err)
	}

	return nil
}

type Supervisor struct {
	dataDir string
	configs []RelayConfig
	gate    func(uint) udprelay.Gate
}

func NewSupervisor(dataDir string, configs []RelayConfig, gate func(uint) udprelay.Gate) *Supervisor {
	return &Supervisor{dataDir: dataDir, configs: configs, gate: gate}
}

func (s *Supervisor) Enable(app *nodus.Context) error {
	for _, rc := range s.configs {
		if err := app.Go(func(ctx context.Context) error {
			s.serveRelay(ctx, rc)

			return nil
		}); err != nil {
			return err
		}
	}

	return nil
}

func (s *Supervisor) serveRelay(ctx context.Context, rc RelayConfig) {
	dir := filepath.Join(s.dataDir, "relay", rc.Name)
	backoff := time.Second

	for {
		start := time.Now()

		r, err := newRelay(dir, rc)
		if err == nil {
			err = r.Serve(ctx, s.gate(rc.UserID))
		}

		if ctx.Err() != nil {
			return
		}

		_ = caelum.Error("relay failed", caelum.String("relay", rc.Name), caelum.Err(err))

		if time.Since(start) > time.Minute {
			backoff = time.Second
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}

		backoff = min(backoff*2, maxRelayBackoff)
	}
}

func newRelay(dir string, rc RelayConfig) (*Relay, error) {
	static, err := parseRelayStatic(rc.StaticAddrs)
	if err != nil {
		return nil, err
	}

	return &Relay{
		name: rc.Name,
		srv: &tsnet.Server{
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
		},
		port:   rc.Port,
		static: static,
	}, nil
}

func parseRelayStatic(in []string) ([]netip.AddrPort, error) {
	out := make([]netip.AddrPort, 0, len(in))
	for _, s := range in {
		ap, err := netip.ParseAddrPort(s)
		if err != nil {
			return nil, fmt.Errorf("invalid static endpoint %q: %w", s, err)
		}

		out = append(out, ap)
	}

	return out, nil
}

func (r *Relay) Serve(ctx context.Context, gate udprelay.Gate) error {
	defer func() { _ = r.srv.Close() }()

	if _, err := r.srv.Up(ctx); err != nil {
		return err
	}

	lc, err := r.srv.LocalClient()
	if err != nil {
		return err
	}

	if err := udprelay.Attach(r.srv.Sys(), gate); err != nil {
		return err
	}

	_, err = lc.EditPrefs(ctx, &ipn.MaskedPrefs{
		RelayServerPortSet:            true,
		RelayServerStaticEndpointsSet: true,
		Prefs: ipn.Prefs{
			RelayServerPort:            &r.port,
			RelayServerStaticEndpoints: r.static,
		},
	})
	if err != nil {
		return fmt.Errorf("enable relay server: %w", err)
	}

	_ = caelum.Info("peer relay enabled", caelum.String("relay", r.name), caelum.Int("udp_port", int(r.port)))

	<-ctx.Done()

	return nil
}
