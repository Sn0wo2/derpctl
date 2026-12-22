package control

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/Sn0wo2/caelum"
	"github.com/veynu/nodus"
	"gorm.io/gorm"

	"github.com/Sn0wo2/derpctl/internal/hub"
	"github.com/Sn0wo2/derpctl/internal/logx"
	"github.com/Sn0wo2/derpctl/internal/netx"
	"github.com/Sn0wo2/derpctl/internal/store"
	"github.com/Sn0wo2/derpctl/internal/wire"
)

const (
	recordsLimit = 2000
	maxBackoff   = 30 * time.Second
)

type Config struct {
	PullInterval   time.Duration
	RequestTimeout time.Duration
}

var DefaultConfig = Config{
	PullInterval:   5 * time.Second,
	RequestTimeout: 30 * time.Second,
}

type target struct {
	url, token string
}

type Scheduler struct {
	cfg     Config
	db      *gorm.DB
	hub     *hub.Hub
	manager *nodus.Manager
	targets map[uint]target
}

func New(db *gorm.DB, h *hub.Hub, cfg Config) *Scheduler {
	cfg.PullInterval = cmp.Or(max(cfg.PullInterval, 0), DefaultConfig.PullInterval)
	cfg.RequestTimeout = cmp.Or(max(cfg.RequestTimeout, 0), DefaultConfig.RequestTimeout)

	return &Scheduler{cfg: cfg, db: db, hub: h, targets: map[uint]target{}}
}

func (s *Scheduler) Enable(app *nodus.Context) error {
	s.manager = nodus.NewManager(app)

	return app.Go(func(ctx context.Context) error {
		tick := time.NewTicker(s.cfg.PullInterval)
		defer tick.Stop()

		for {
			changed, _ := s.hub.Published(ctx)

			s.reconcile(ctx)

			select {
			case <-ctx.Done():
				return nil
			case <-changed:
			case <-tick.C:
			}
		}
	})
}

func (s *Scheduler) reconcile(ctx context.Context) {
	var workers []store.Worker
	if err := s.db.WithContext(ctx).Select("id", "api_url", "api_token").Where("enabled = ? AND api_url <> ''", true).Find(&workers).Error; err != nil {
		if ctx.Err() == nil {
			logx.Error("control: list workers", caelum.Err(err))
		}

		return
	}

	name := func(id uint) string { return "worker-" + strconv.FormatUint(uint64(id), 10) }

	wanted := make(map[uint]target, len(workers))
	for _, w := range workers {
		wanted[w.ID] = target{url: w.APIURL, token: w.APIToken}
	}

	for id, t := range s.targets {
		if next, ok := wanted[id]; ok && next == t {
			continue
		}

		if err := s.manager.Unregister(name(id)); err != nil {
			if ctx.Err() == nil {
				logx.Warn("control: stop worker supervisor", caelum.Uint("worker", id), caelum.Err(err))
			}

			continue
		}

		delete(s.targets, id)
	}

	for id, t := range wanted {
		if _, ok := s.targets[id]; ok {
			continue
		}

		plugin := nodus.Func(func(ctx *nodus.Context) error {
			return ctx.Go(func(ctx context.Context) error {
				s.supervise(ctx, id, t.url, t.token)

				return nil
			})
		})

		if err := s.manager.Register(name(id), plugin); err != nil {
			if ctx.Err() == nil {
				logx.Warn("control: register worker supervisor", caelum.Uint("worker", id), caelum.Err(err))
			}

			continue
		}

		if err := s.manager.Enable(name(id)); err != nil {
			if ctx.Err() == nil {
				logx.Warn("control: start worker supervisor", caelum.Uint("worker", id), caelum.Err(err))
			}

			continue
		}

		s.targets[id] = t
	}
}

func (s *Scheduler) supervise(ctx context.Context, id uint, apiURL, token string) {
	tr, base := netx.Transport(apiURL)
	defer tr.CloseIdleConnections()

	c := &client{http: &http.Client{
		Transport:     tr,
		Timeout:       s.cfg.RequestTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}, base: base, token: token}
	backoff := time.Second

	for ctx.Err() == nil {
		changed, more, err := s.sync(ctx, c, id, apiURL)

		wait := s.cfg.PullInterval

		switch {
		case err != nil:
			if ctx.Err() != nil {
				return
			}

			logx.Warn("control: worker sync failed", caelum.Uint("worker", id), caelum.Err(err))

			wait, backoff = backoff, min(backoff*2, maxBackoff)
		case more:
			wait, backoff = 0, time.Second
		default:
			backoff = time.Second
		}

		timer := time.NewTimer(wait)

		select {
		case <-ctx.Done():
		case <-changed:
		case <-timer.C:
		}

		timer.Stop()
	}
}

func (s *Scheduler) sync(ctx context.Context, c *client, id uint, addr string) (<-chan struct{}, bool, error) {
	var (
		rep  wire.RecordsResponse
		more bool
	)

	errs := []error{c.do(ctx, http.MethodGet, wire.PathWorkerRecords+"?limit="+strconv.Itoa(recordsLimit), nil, &rep)}

	if errs[0] == nil {
		acked, err := s.hub.Ingest(ctx, id, addr, &rep)
		errs = append(errs, err)

		if err == nil {
			more = len(rep.Records) == recordsLimit

			if len(rep.Records) > 0 && acked > 0 {
				errs = append(errs, c.do(ctx, http.MethodPost, wire.PathWorkerAck, wire.AckRequest{Seq: acked}, nil))
			}
		}
	}

	p, changed, err := s.hub.Policy(ctx, id)
	if err == nil && rep.Info.AppliedRevision < p.Revision {
		err = c.do(ctx, http.MethodPut, wire.PathWorkerPolicy, p, nil)
	}

	return changed, more, errors.Join(append(errs, err)...)
}

type client struct {
	http        *http.Client
	base, token string
}

func (c *client) do(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader

	if in != nil {
		data, err := json.Marshal(in)
		if err != nil {
			return err
		}

		body = bytes.NewReader(data)
	}

	req, err := http.NewRequestWithContext(ctx, method, c.base+path, body)
	if err != nil {
		return err
	}

	req.Header.Set("Authorization", "Bearer "+c.token)

	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}

	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode/100 != 2 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))

		return fmt.Errorf("%s %s: %s: %s", method, path, resp.Status, bytes.TrimSpace(msg))
	}

	if out == nil {
		return nil
	}

	return json.NewDecoder(resp.Body).Decode(out)
}
