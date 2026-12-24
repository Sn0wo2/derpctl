package stats

import (
	"context"
	"maps"
	"time"

	"github.com/Sn0wo2/caelum"
	"github.com/Sn0wo2/derpctl/internal/storage"
	"gorm.io/gorm"
)

type Scheduler struct {
	DB      *gorm.DB
	Config  ScheduleConfig
	Live    *LiveRegistry
	Changed func()
}

type ScheduleConfig struct {
	HourlyRetention  time.Duration
	DailyRetention   time.Duration
	SessionRetention time.Duration
	ScheduleInterval time.Duration
}

func (s *Scheduler) ScheduleLoop(ctx context.Context) error {
	s.Schedule(ctx)

	tick := time.NewTicker(s.Config.ScheduleInterval)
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

func (s *Scheduler) Schedule(ctx context.Context) {
	db := s.DB.WithContext(ctx)
	now := time.Now().UTC()

	s.Live.mu.Lock()
	maps.DeleteFunc(s.Live.live, func(_ uint, set LiveSet) bool { return now.Sub(set.at) >= storage.WorkerOnlineWindow })
	s.Live.mu.Unlock()

	reset, err := ResetQuotas(db, now)
	if reset > 0 {
		_ = caelum.Info("quota periods reset", caelum.Int("rows", reset))

		s.Changed()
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
			ID               uint
			QuotaReset       string
			QuotaResetDay    int
			QuotaPeriodStart time.Time
		}

		err := db.Model(model).
			Select("id", "quota_reset", "quota_reset_day", "quota_period_start").
			Where("quota_reset IN ?", []string{storage.ResetDaily, storage.ResetWeekly, storage.ResetMonthly}).
			Find(&periods).Error
		if err != nil {
			return total, err
		}

		for _, p := range periods {
			start := storage.PeriodStart(p.QuotaReset, p.QuotaResetDay, now)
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

func (s *Scheduler) Cleanup(db *gorm.DB, now time.Time) error {
	for _, c := range []struct {
		model     any
		column    string
		retention time.Duration
		step      time.Duration
	}{
		{&storage.TrafficHourly{}, "bucket", s.Config.HourlyRetention, time.Hour},
		{&storage.TrafficDaily{}, "bucket", s.Config.DailyRetention, 24 * time.Hour},
		{&storage.Session{}, "ended_at", s.Config.SessionRetention, 0},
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
