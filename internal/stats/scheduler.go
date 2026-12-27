package stats

import (
	"context"
	"time"

	"github.com/Sn0wo2/caelum"
	"github.com/Sn0wo2/derpctl/internal/storage"
	"gorm.io/gorm"
)

func (s *Accounting) ScheduleLoop(ctx context.Context) error {
	s.Schedule(ctx)

	tick := time.NewTicker(s.ScheduleInterval)
	defer tick.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
			s.Schedule(ctx)
		}
	}
}

func (s *Accounting) Schedule(ctx context.Context) {
	db := s.DB.WithContext(ctx)
	now := time.Now().UTC()

	reset, err := ResetQuotas(db, now)
	if reset > 0 {
		_ = caelum.Info("quota periods reset", caelum.Int("rows", reset))

		s.NotifyChange()
	}

	if err != nil && ctx.Err() == nil {
		_ = caelum.Error("reset quota periods", caelum.Err(err))
	}

	if err := s.Cleanup(db, now); err != nil && ctx.Err() == nil {
		_ = caelum.Error("retention cleanup", caelum.Err(err))
	}
}

func ResetQuotas(db *gorm.DB, now time.Time) (int, error) {
	total := 0

	for _, model := range []any{&storage.User{}, &storage.Device{}} {
		var periods []struct {
			QuotaReset    string
			QuotaResetDay int
		}

		err := db.Model(model).
			Distinct("quota_reset", "quota_reset_day").
			Where("quota_period_start < ?", now.UTC().Truncate(24*time.Hour)).
			Where("quota_reset IN ?", []string{storage.ResetDaily, storage.ResetWeekly, storage.ResetMonthly}).
			Find(&periods).Error
		if err != nil {
			return total, err
		}

		for _, p := range periods {
			start := storage.PeriodStart(p.QuotaReset, p.QuotaResetDay, now)

			res := db.Model(model).
				Where("quota_reset = ? AND quota_reset_day = ? AND quota_period_start < ?", p.QuotaReset, p.QuotaResetDay, start).
				UpdateColumns(map[string]any{"quota_used_up": 0, "quota_used_down": 0, "quota_period_start": start})
			if res.Error != nil {
				return total, res.Error
			}

			total += int(res.RowsAffected)
		}
	}

	return total, nil
}

func (s *Accounting) Cleanup(db *gorm.DB, now time.Time) error {
	for _, c := range []struct {
		model     any
		column    string
		retention time.Duration
		step      time.Duration
	}{
		{&storage.TrafficHourly{}, "bucket", s.HourlyRetention, time.Hour},
		{&storage.TrafficDaily{}, "bucket", s.DailyRetention, 24 * time.Hour},
		{&storage.Session{}, "ended_at", s.SessionRetention, 0},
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
