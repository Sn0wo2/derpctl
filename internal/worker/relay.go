package worker

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"net/netip"
	"path/filepath"
	"sync"
	"time"

	"github.com/Sn0wo2/caelum"
	"github.com/veynu/nodus"
	"tailscale.com/envknob"
	"tailscale.com/ipn"
	"tailscale.com/tsnet"

	"github.com/Sn0wo2/derpctl/internal/logx"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/Sn0wo2/derpctl/internal/worker/peer"
)

const maxRelayBackoff = 5 * time.Minute

type relay struct {
	srv    *tsnet.Server
	port   uint16
	static []netip.AddrPort
}

type relaySupervisor struct {
	worker *Worker

	mu      sync.Mutex
	desired *wire.RelayConfig
	wake    chan struct{}
}

func newRelaySupervisor(w *Worker) (*relaySupervisor, error) {
	cfg := w.cfg
	if cfg.RelayAuthKey == "" && cfg.RelayStateDir == "" {
		return nil, errors.New("relay requires --relay-auth-key or an existing --relay-state-dir")
	}

	return &relaySupervisor{worker: w, wake: make(chan struct{}, 1)}, nil
}

func (s *relaySupervisor) Enable(app *nodus.Context) error {
	launch := func(plan wire.RelayConfig) *nodus.Context {
		r, err := newRelay(s.worker.cfg, plan)
		if err != nil {
			logx.Error("relay start failed", caelum.Err(err))

			return nil
		}

		child := app.Fork().WithErrorHandler(func(*nodus.Context, error) error { return nil })
		if _, err := child.Register(r.srv); err != nil {
			_ = r.srv.Close()

			child.Stop(err)

			return nil
		}

		if err := child.Go(func(ctx context.Context) error {
			defer child.Stop(nil)

			if err := r.serve(ctx, s.worker); err != nil && ctx.Err() == nil {
				logx.Error("relay stopped", caelum.Err(err))
			}

			return nil
		}); err != nil {
			child.Stop(err)
		}

		return child
	}

	return app.Go(func(ctx context.Context) error {
		var (
			running *nodus.Context
			retry   *time.Timer
			key     string
			backoff = time.Second
		)

		defer func() {
			if running != nil {
				_ = running.Close()
			}

			if retry != nil {
				retry.Stop()
			}
		}()

		for {
			plan := s.plan()

			next := "disabled"
			if plan.Enabled {
				next = fmt.Sprintf("%+v", plan)
			}

			if next != key {
				if running != nil {
					_ = running.Close()
					running = nil
				}

				if retry != nil {
					retry.Stop()
					retry = nil
				}

				key, backoff = next, time.Second

				if plan.Enabled {
					running = launch(plan)
				}
			}

			var (
				done <-chan struct{}
				fire <-chan time.Time
			)

			if running != nil {
				done = running.Closed()
			}

			if retry != nil {
				fire = retry.C
			}

			select {
			case <-ctx.Done():
				return nil
			case <-s.wake:
			case <-done:
				running = nil
				retry = time.NewTimer(backoff)
				backoff = min(backoff*2, maxRelayBackoff)
			case <-fire:
				retry = nil
				running = launch(plan)
			}
		}
	})
}

func (s *relaySupervisor) update(p *wire.RelayConfig) {
	s.mu.Lock()
	s.desired = p
	s.mu.Unlock()

	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *relaySupervisor) plan() wire.RelayConfig {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.desired != nil {
		return *s.desired
	}

	return wire.RelayConfig{
		Enabled:     s.worker.cfg.RelayEnabled,
		Port:        int(s.worker.cfg.RelayPort),
		ControlURL:  s.worker.cfg.RelayControlURL,
		Hostname:    s.worker.cfg.RelayHostname,
		Tags:        s.worker.cfg.RelayTags,
		StaticAddrs: s.worker.cfg.RelayStaticEndpoints,
	}
}

func newRelay(cfg Config, rc wire.RelayConfig) (*relay, error) {
	envknob.SetNoLogsNoSupport()

	if rc.Port < 0 || rc.Port > math.MaxUint16 {
		return nil, fmt.Errorf("relay port %d out of range", rc.Port)
	}

	static := make([]netip.AddrPort, 0, len(rc.StaticAddrs))
	for _, s := range rc.StaticAddrs {
		ap, err := netip.ParseAddrPort(s)
		if err != nil {
			return nil, fmt.Errorf("invalid relay static endpoint %q: %w", s, err)
		}

		static = append(static, ap)
	}

	return &relay{
		srv: &tsnet.Server{
			Dir:           cmp.Or(cfg.RelayStateDir, filepath.Join(cfg.DataDir, "relay")),
			Hostname:      rc.Hostname,
			AuthKey:       cfg.RelayAuthKey,
			ControlURL:    rc.ControlURL,
			AdvertiseTags: rc.Tags,
			Logf:          logx.Logf("relay: ", caelum.LevelDebug),
			UserLogf:      logx.Logf("relay: ", caelum.LevelInfo),
		},
		port:   uint16(rc.Port),
		static: static,
	}, nil
}

func (r *relay) serve(ctx context.Context, w *Worker) error {
	if _, err := r.srv.Up(ctx); err != nil {
		return err
	}

	lc, err := r.srv.LocalClient()
	if err != nil {
		return err
	}

	if err := peer.Attach(r.srv.Sys(), w); err != nil {
		return err
	}

	port := r.port

	_, err = lc.EditPrefs(ctx, &ipn.MaskedPrefs{
		RelayServerPortSet:            true,
		RelayServerStaticEndpointsSet: true,
		Prefs: ipn.Prefs{
			RelayServerPort:            &port,
			RelayServerStaticEndpoints: r.static,
		},
	})
	if err != nil {
		return fmt.Errorf("enable relay server: %w", err)
	}

	logx.Info("peer relay enabled", caelum.Int("udp_port", int(port)))

	<-ctx.Done()

	return nil
}
