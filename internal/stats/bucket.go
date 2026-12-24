package stats

import "time"

func BucketOf(at, now time.Time, retention, step time.Duration) (int64, bool) {
	b := at.Truncate(step)

	return b.Unix(), !b.Before(now.Add(-retention).Truncate(step))
}
