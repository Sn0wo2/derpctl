package control

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/Sn0wo2/caelum"
	httpx "github.com/Sn0wo2/derpctl/internal/common/http"
	"github.com/Sn0wo2/derpctl/internal/storage"
	"github.com/Sn0wo2/derpctl/internal/transport"
	"github.com/Sn0wo2/derpctl/internal/wire"
	"github.com/cenkalti/backoff/v5"
	"github.com/go-resty/resty/v2"
	"github.com/veynu/nodus"
	"gorm.io/gorm"
)

const (
	recordsLimit = 2000
	maxBackoff   = 30 * time.Second
)

type (
	Target struct{ url, token string }
	Runner struct {
		Target
		cancel context.CancelFunc
		done   chan struct{}
	}
)

type SyncSource interface {
	Ingest(ctx context.Context, id uint, addr string, rep *wire.RecordsResponse) (int64, error)
	Policy(ctx context.Context, id uint) (wire.Policy, <-chan struct{}, error)
	Published(ctx context.Context) (<-chan struct{}, error)
}

type ControlConfig struct {
	PullInterval   time.Duration
	RequestTimeout time.Duration
}

type Control struct {
	db      *gorm.DB
	engine  SyncSource
	cfg     ControlConfig
	running map[uint]Runner
}

func NewControl(db *gorm.DB, engine SyncSource, cfg ControlConfig) *Control {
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
		SetTransport(tr).SetRedirectPolicy(resty.NoRedirectPolicy())
	b := backoff.NewExponentialBackOff()
	b.InitialInterval, b.RandomizationFactor, b.Multiplier, b.MaxInterval = time.Second, 0, 2, maxBackoff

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
			if wait == backoff.Stop {
				wait = maxBackoff
			}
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

	errs := []error{httpx.Call(ctx, client, http.MethodGet, wire.PathWorkerRecords+"?limit="+strconv.Itoa(recordsLimit), nil, &rep)}
	if errs[0] == nil {
		acked, err := c.engine.Ingest(ctx, id, addr, &rep)

		errs = append(errs, err)
		if err == nil {
			more = len(rep.Records) == recordsLimit
			if len(rep.Records) > 0 && acked > 0 {
				errs = append(errs, httpx.Call(ctx, client, http.MethodPost, wire.PathWorkerAck, wire.AckRequest{Seq: acked}, nil))
			}
		}
	}

	p, changed, err := c.engine.Policy(ctx, id)
	if !rep.Info.VerifyClients {
		p.Verification = nil
	}
	if errs[0] == nil && err == nil && rep.Info.AppliedRevision < p.Revision {
		err = httpx.Call(ctx, client, http.MethodPut, wire.PathWorkerPolicy, p, nil)
	}

	return changed, more, errors.Join(append(errs, err)...)
}
