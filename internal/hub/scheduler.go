package hub

import (
	"context"
	"time"

	"github.com/Sn0wo2/caelum"
	"gorm.io/gorm"

	"github.com/Sn0wo2/derpctl/internal/logx"
	"github.com/Sn0wo2/derpctl/internal/store"
)

func (h *Hub) scheduleLoop(ctx context.Context) error {
	h.schedule(ctx)

	tick := time.NewTicker(h.cfg.ScheduleInterval)
	defer tick.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
			h.schedule(ctx)
		}
	}
}

func (h *Hub) schedule(ctx context.Context) {
	h.liveByWorker()

	db := h.db.WithContext(ctx)
	now := time.Now().UTC()

	reset, err := resetQuotas(db, now)
	if reset > 0 {
		logx.Info("quota periods reset", caelum.Int("rows", reset))
		h.Changed()
	}

	if err != nil {
		logFailure(ctx, "reset quota periods", err)
	}

	if err := h.cleanup(db, now); err != nil {
		logFailure(ctx, "retention cleanup", err)
	}
}

func resetQuotas(db *gorm.DB, now time.Time) (int, error) {
	total := 0

	for _, model := range []any{&store.User{}, &store.Device{}} {
		var periods []struct {
			ID               uint
			QuotaReset       string
			QuotaResetDay    int
			QuotaPeriodStart time.Time
		}

		err := db.Model(model).
			Select("id", "quota_reset", "quota_reset_day", "quota_period_start").
			Where("quota_reset IN ?", []string{store.ResetDaily, store.ResetWeekly, store.ResetMonthly}).
			Find(&periods).Error
		if err != nil {
			return total, err
		}

		for _, p := range periods {
			start := store.PeriodStart(p.QuotaReset, p.QuotaResetDay, now)
			if !p.QuotaPeriodStart.Before(start) {
				continue
			}

			res := db.Model(model).
				Where("id = ? AND quota_period_start < ?", p.ID, start).
				UpdateColumns(map[string]any{"quota_used_up": 0, "quota_used_down": 0, "quota_period_start": start})
			if res.Error != nil {
				return total, res.Error
			}

			total += int(res.RowsAffected)
		}
	}

	return total, nil
}

func (h *Hub) cleanup(db *gorm.DB, now time.Time) error {
	for _, c := range []struct {
		model     any
		column    string
		retention time.Duration
		step      time.Duration
	}{
		{&store.TrafficHourly{}, "bucket", h.cfg.HourlyRetention, time.Hour},
		{&store.TrafficDaily{}, "bucket", h.cfg.DailyRetention, 24 * time.Hour},
		{&store.Session{}, "ended_at", h.cfg.SessionRetention, 0},
	} {
		cutoff := now.Add(-c.retention)
		if c.step > 0 {
			cutoff = cutoff.Truncate(c.step)
		}

		if err := db.Where(c.column+" < ?", cutoff).Delete(c.model).Error; err != nil {
			return err
		}
	}

	return nil
}
