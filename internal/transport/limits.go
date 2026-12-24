package transport

import (
	"context"
	"math"
	"os"
	"sync"
	"time"

	"golang.org/x/time/rate"
	"tailscale.com/derp"
)

const maxChunk = derp.MaxPacketSize + derp.KeyLen

type Bucket struct {
	sync.Mutex
	limiter *rate.Limiter
	changed chan struct{}
}

type Limits struct {
	up, down Bucket
}

func (l *Limits) Set(upBps, downBps int64) {
	for i, b := range [2]*Bucket{&l.up, &l.down} {
		bps := [2]int64{upBps, downBps}[i]
		burst := int(min(max(maxChunk, bps), math.MaxInt32))

		b.Lock()

		var changed bool

		switch {
		case bps <= 0:
			changed = b.limiter != nil
			b.limiter = nil
		case b.limiter == nil:
			b.limiter = rate.NewLimiter(rate.Limit(bps), burst)
			changed = true
		default:
			changed = b.limiter.Limit() != rate.Limit(bps)
			b.limiter.SetLimit(rate.Limit(bps))
			b.limiter.SetBurst(burst)
		}

		if changed && b.changed != nil {
			close(b.changed)
			b.changed = nil
		}

		b.Unlock()
	}
}

func Allow(n int, src, dst *Limits) bool {
	var a, b *rate.Limiter

	if src != nil {
		src.up.Lock()
		defer src.up.Unlock()

		a = src.up.limiter
	}

	if dst != nil {
		dst.down.Lock()
		defer dst.down.Unlock()

		b = dst.down.limiter
	}

	if a == nil && b == nil {
		return true
	}

	now := time.Now()
	if (a != nil && a.TokensAt(now) < float64(n)) || (b != nil && b.TokensAt(now) < float64(n)) {
		return false
	}

	return (a == nil || a.AllowN(now, n)) && (b == nil || b.AllowN(now, n))
}

type Deadline struct {
	mu      sync.Mutex
	at      time.Time
	changed chan struct{}
}

func (d *Deadline) Set(t time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.at = t
	if d.changed != nil {
		close(d.changed)
		d.changed = nil
	}
}

func (b *Bucket) Wait(ctx context.Context, d *Deadline, n int) error {
	for {
		b.Lock()
		if b.limiter == nil {
			b.Unlock()

			return nil
		}

		if b.changed == nil {
			b.changed = make(chan struct{})
		}

		changed := b.changed
		r := b.limiter.ReserveN(time.Now(), n)
		b.Unlock()

		if !r.OK() {
			return os.ErrDeadlineExceeded
		}

		if r.Delay() == 0 {
			return nil
		}

		var timer *time.Timer

	wait:
		for {
			d.mu.Lock()

			at := d.at
			if d.changed == nil {
				d.changed = make(chan struct{})
			}

			dChanged := d.changed
			d.mu.Unlock()

			now := time.Now()
			if !at.IsZero() && !now.Before(at) {
				r.CancelAt(now)

				return os.ErrDeadlineExceeded
			}

			delay := r.DelayFrom(now)
			if delay <= 0 {
				return nil
			}

			if !at.IsZero() {
				delay = min(delay, at.Sub(now))
			}

			if timer == nil {
				timer = time.NewTimer(delay)
			} else {
				timer.Reset(delay)
			}

			select {
			case <-ctx.Done():
				timer.Stop()
				r.Cancel()

				return ctx.Err()
			case <-dChanged:
			case <-changed:
				timer.Stop()
				r.Cancel()

				break wait
			case <-timer.C:
			}
		}
	}
}
