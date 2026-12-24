package control

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/Sn0wo2/caelum"
	"github.com/Sn0wo2/derpctl/internal/storage"
	"github.com/Sn0wo2/derpctl/internal/transport"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/cenkalti/backoff/v5"
	"github.com/go-resty/resty/v2"
	"github.com/veynu/nodus"
	"gorm.io/gorm"
)

type (
	Target struct{ url, token string }
	Runner struct {
		Target
		cancel context.CancelFunc
		done   chan struct{}
	}
)

type ControlConfig struct {
	PullInterval   time.Duration
	RequestTimeout time.Duration
}

type Control struct {
	db      *gorm.DB
	engine  *Engine
	cfg     ControlConfig
	running map[uint]Runner
}

func NewControl(db *gorm.DB, engine *Engine, cfg ControlConfig) *Control {
	return &Control{db: db, engine: engine, cfg: cfg, running: map[uint]Runner{}}
}

func (c *Control) Enable(app *nodus.Context) error {
	return app.Go(func(ctx context.Context) error {
		defer func() {
			for id := range c.running {
				c.Stop(id)
			}
		}()

		tick := time.NewTicker(c.cfg.PullInterval)
		defer tick.Stop()

		for {
			changed, _ := c.engine.Published(ctx)
			c.Reconcile(ctx)

			select {
			case <-ctx.Done():
				return nil
			case <-changed:
			case <-tick.C:
			}
		}
	})
}

func (c *Control) Reconcile(ctx context.Context) {
	var workers []storage.Worker
	if err := c.db.WithContext(ctx).Select("id", "api_url", "api_token").Where("enabled = ? AND api_url <> ?", true, "").Find(&workers).Error; err != nil {
		if ctx.Err() == nil {
			_ = caelum.Error("control: list workers", caelum.Err(err))
		}

		return
	}

	wanted := make(map[uint]Target, len(workers))
	for _, w := range workers {
		wanted[w.ID] = Target{url: w.APIURL, token: w.APIToken}
	}

	for id, r := range c.running {
		if next, ok := wanted[id]; ok && next == r.Target {
			continue
		}

		c.Stop(id)
	}

	for id, t := range wanted {
		if _, ok := c.running[id]; ok {
			continue
		}

		c.Start(ctx, id, t)
	}
}

func (c *Control) Start(ctx context.Context, id uint, t Target) {
	sctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})

	c.running[id] = Runner{Target: t, cancel: cancel, done: done}
	go func() {
		defer close(done)

		c.Supervise(sctx, id, t)
	}()
}

func (c *Control) Stop(id uint) {
	r := c.running[id]
	r.cancel()
	<-r.done
	delete(c.running, id)
}

func (c *Control) Supervise(ctx context.Context, id uint, t Target) {
	tr, base := transport.Transport(t.url)
	defer tr.CloseIdleConnections()

	client := resty.New().SetBaseURL(base).SetAuthToken(t.token).SetTimeout(c.cfg.RequestTimeout).
		SetTransport(tr).SetRedirectPolicy(resty.NoRedirectPolicy()).
		OnAfterResponse(func(_ *resty.Client, resp *resty.Response) error {
			if !resp.IsSuccess() {
				return fmt.Errorf("%s %s: %s: %s", resp.Request.Method, resp.Request.URL, resp.Status(), bytes.TrimSpace(resp.Body()))
			}

			return nil
		})
	b := backoff.ExponentialBackOff{InitialInterval: time.Second, Multiplier: 2, MaxInterval: 30 * time.Second}

	for ctx.Err() == nil {
		changed, more, err := c.Sync(ctx, id, t.url, client)
		wait := c.cfg.PullInterval

		switch {
		case err != nil:
			if ctx.Err() != nil {
				return
			}

			_ = caelum.Warn("control: worker sync failed", caelum.Uint("worker", id), caelum.Err(err))

			wait = b.NextBackOff()
		case more:
			wait = 0

			b.Reset()
		default:
			b.Reset()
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

func (c *Control) Sync(ctx context.Context, id uint, addr string, client *resty.Client) (<-chan struct{}, bool, error) {
	var (
		rep  wire.RecordsResponse
		more bool
	)

	_, fetchErr := client.R().SetContext(ctx).SetQueryParam("limit", strconv.Itoa(wire.MaxRecords)).SetResult(&rep).Get(wire.PathWorkerRecords)

	var ingestErr error

	if fetchErr == nil {
		var acked int64

		acked, ingestErr = c.engine.Ingest(ctx, id, addr, &rep)
		if ingestErr == nil {
			more = len(rep.Records) == wire.MaxRecords
			if len(rep.Records) > 0 && acked > 0 {
				_, ingestErr = client.R().SetContext(ctx).SetBody(wire.AckRequest{Seq: acked}).Post(wire.PathWorkerAck)
			}
		}
	}

	p, changed, err := c.engine.Policy(ctx, id)
	if !rep.Info.VerifyClients {
		p.Verification = nil
	}

	if fetchErr == nil && err == nil && rep.Info.AppliedRevision < p.Revision {
		_, err = client.R().SetContext(ctx).SetBody(p).Put(wire.PathWorkerPolicy)
	}

	return changed, more, errors.Join(fetchErr, ingestErr, err)
}
