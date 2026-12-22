package store

import "time"

func PeriodStart(reset string, day int, now time.Time) time.Time {
	now = now.UTC()
	year, month, today := now.Date()
	midnight := time.Date(year, month, today, 0, 0, 0, 0, time.UTC)

	switch reset {
	case ResetDaily:
		return midnight
	case ResetWeekly:
		back := (int(now.Weekday()) - day%7 + 7) % 7

		return midnight.AddDate(0, 0, -back)
	case ResetMonthly:
		if start := monthlyBoundary(year, month, day); !start.After(now) {
			return start
		}

		return monthlyBoundary(year, month-1, day)
	default:
		return time.Time{}
	}
}

func monthlyBoundary(year int, month time.Month, day int) time.Time {
	last := time.Date(year, month+1, 0, 0, 0, 0, 0, time.UTC).Day()

	return time.Date(year, month, min(max(day, 1), last), 0, 0, 0, 0, time.UTC)
}
