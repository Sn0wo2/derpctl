package store

import "time"

func (d *Device) Allowed(u *User, now time.Time) bool {
	until := d.ValidUntil(u)

	return d.Active && !d.Banned && !d.Exceeded(d.Usage) &&
		(until == nil || now.Before(*until)) &&
		(u == nil || (!u.Banned && !u.Exceeded(u.Usage)))
}

func (d *Device) ValidUntil(u *User) *time.Time {
	if u == nil || u.ExpiresAt == nil || (d.ExpiresAt != nil && d.ExpiresAt.Before(*u.ExpiresAt)) {
		return d.ExpiresAt
	}

	return u.ExpiresAt
}

func (d *Device) EffectiveRates(u *User) (up, down int64) {
	up, down = d.RateUpBps, d.RateDownBps

	if u != nil {
		if up <= 0 {
			up = u.RateUpBps
		}

		if down <= 0 {
			down = u.RateDownBps
		}
	}

	return max(up, 0), max(down, 0)
}

func (d *Device) EffectiveKickSeq(u *User) int64 {
	if u == nil {
		return d.KickSeq
	}

	return d.KickSeq + u.KickSeq
}
