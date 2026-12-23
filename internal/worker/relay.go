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

	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/Sn0wo2/udprelay"
)

const maxRelayBackoff = 5 * time.Minute

type Relay struct {
	srv    *tsnet.Server
	port   uint16
	static []netip.AddrPort
}

type RelaySupervisor struct {
	worker  *Worker
	mu      sync.Mutex
	desired *wire.RelayConfig
	wake    chan struct{}
}

func NewRelaySupervisor(w *Worker) (*RelaySupervisor, error) {
	cfg := w.cfg
	if cfg.RelayAuthKey == "" && cfg.RelayStateDir == "" {
		return nil, errors.New("relay requires --relay-auth-key or an existing --relay-state-dir")
	}

	return &RelaySupervisor{worker: w, wake: make(chan struct{}, 1)}, nil
}

func (s *RelaySupervisor) Enable(app *nodus.Context) error {
	return app.Go(func(ctx context.Context) error {
		w := s.worker

		var (
			stop    func()
			stopped chan struct{}
			retry   *time.Timer
			fire    <-chan time.Time
			key     string
			backoff = time.Second
		)

		halt := func() {
			if stop != nil {
				stop()
				<-stopped
				stop, stopped = nil, nil
			}

			if retry != nil {
				retry.Stop()
				retry, fire = nil, nil
			}
		}
		defer halt()

		launch := func(plan wire.RelayConfig) {
			r, err := NewRelay(w.cfg, plan)
			if err != nil {
				_ = caelum.Error("relay start failed", caelum.Err(err))

				return
			}

			rctx, cancel := context.WithCancel(ctx)

			done := make(chan struct{})
			go func() {
				defer close(done)
				defer cancel()
				defer func() { _ = r.srv.Close() }()

				if err := r.Serve(rctx, w); err != nil && rctx.Err() == nil {
					_ = caelum.Error("relay stopped", caelum.Err(err))
				}
			}()

			stop, stopped = func() { cancel(); _ = r.srv.Close() }, done
		}
		for {
			plan := s.Plan()

			next := "disabled"
			if plan.Enabled {
				next = fmt.Sprintf("%+v", plan)
			}

			if next != key {
				halt()

				key, backoff = next, time.Second

				if plan.Enabled {
					launch(plan)
				}
			}

			select {
			case <-ctx.Done():
				return nil
			case <-s.wake:
			case <-stopped:
				stop, stopped = nil, nil
				retry = time.NewTimer(backoff)
				fire = retry.C
				backoff = min(backoff*2, maxRelayBackoff)
			case <-fire:
				retry, fire = nil, nil

				launch(plan)
			}
		}
	})
}

func (s *RelaySupervisor) Update(p *wire.RelayConfig) {
	s.mu.Lock()
	s.desired = p
	s.mu.Unlock()

	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *RelaySupervisor) Plan() wire.RelayConfig {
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

func NewRelay(cfg Config, rc wire.RelayConfig) (*Relay, error) {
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

	return &Relay{
		srv: &tsnet.Server{
			Dir:           cmp.Or(cfg.RelayStateDir, filepath.Join(cfg.DataDir, "relay")),
			Hostname:      rc.Hostname,
			AuthKey:       cfg.RelayAuthKey,
			ControlURL:    rc.ControlURL,
			AdvertiseTags: rc.Tags,
			Logf: func(format string, args ...any) {
				_ = caelum.Log(caelum.LevelDebug, "relay: "+fmt.Sprintf(format, args...))
			},
			UserLogf: func(format string, args ...any) {
				_ = caelum.Log(caelum.LevelInfo, "relay: "+fmt.Sprintf(format, args...))
			},
		},
		port:   uint16(rc.Port),
		static: static,
	}, nil
}

func (r *Relay) Serve(ctx context.Context, w *Worker) error {
	if _, err := r.srv.Up(ctx); err != nil {
		return err
	}

	lc, err := r.srv.LocalClient()
	if err != nil {
		return err
	}

	if err := udprelay.Attach(r.srv.Sys(), w); err != nil {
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

	_ = caelum.Info("peer relay enabled", caelum.Int("udp_port", int(port)))

	<-ctx.Done()

	return nil
}
