package manager

import (
	"time"

	"github.com/Sn0wo2/derpctl/internal/store"
)

var limitColumns = []string{"quota_bytes", "quota_mode", "quota_reset", "quota_reset_day", "rate_up_bps", "rate_down_bps"}

type limitsInput struct {
	QuotaBytes    *int64  `json:"quota_bytes"`
	QuotaMode     *string `json:"quota_mode"`
	QuotaReset    *string `json:"quota_reset"`
	QuotaResetDay *int    `json:"quota_reset_day"`
	RateUpBps     *int64  `json:"rate_up_bps"`
	RateDownBps   *int64  `json:"rate_down_bps"`
}

func (in *limitsInput) apply(l *store.Limits, usage *store.Usage) error {
	before := *l

	assign(&l.QuotaBytes, in.QuotaBytes)
	assign(&l.QuotaMode, in.QuotaMode)
	assign(&l.QuotaReset, in.QuotaReset)
	assign(&l.QuotaResetDay, in.QuotaResetDay)
	assign(&l.RateUpBps, in.RateUpBps)
	assign(&l.RateDownBps, in.RateDownBps)

	*l = l.WithDefaults()

	if err := validateLimits(l); err != nil {
		return err
	}

	if usage != nil && (l.QuotaReset != before.QuotaReset || l.QuotaResetDay != before.QuotaResetDay) {
		usage.QuotaPeriodStart = store.PeriodStart(l.QuotaReset, l.QuotaResetDay, time.Now())
	}

	return nil
}

func validateLimits(l *store.Limits) error {
	switch {
	case l.QuotaBytes < 0:
		return invalid("quota_bytes must be >= 0")
	case l.RateUpBps < 0, l.RateDownBps < 0:
		return invalid("rate_up_bps and rate_down_bps must be >= 0")
	}

	switch l.QuotaMode {
	case store.QuotaTotal, store.QuotaUp, store.QuotaDown:
	default:
		return invalid("quota_mode must be total, up or down")
	}

	switch l.QuotaReset {
	case store.ResetNone, store.ResetDaily:
		l.QuotaResetDay = 0
	case store.ResetWeekly:
		if l.QuotaResetDay < 0 || l.QuotaResetDay > 6 {
			return invalid("quota_reset_day must be 0-6 (Sunday = 0) for weekly resets")
		}
	case store.ResetMonthly:
		if l.QuotaResetDay < 1 || l.QuotaResetDay > 31 {
			return invalid("quota_reset_day must be 1-31 for monthly resets")
		}
	default:
		return invalid("quota_reset must be none, daily, weekly or monthly")
	}

	return nil
}
