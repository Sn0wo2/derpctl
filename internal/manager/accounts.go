package manager

import (
	"cmp"
	"net/http"
	"time"

	"gorm.io/gorm"

	"github.com/Sn0wo2/derpctl/internal/store"
)

func accountActions[T any](m *Manager, rt router, path string, get apiFunc) {
	update := func(tx *gorm.DB, id uint, values map[string]any) error {
		return ensureAffected(tx.Model(new(T)).Where("id = ?", id).Updates(values))
	}

	actions := map[string]func(id uint, reason string) error{
		"ban": func(id uint, reason string) error {
			return update(m.db, id, map[string]any{"banned": true, "ban_reason": reason})
		},
		"unban": func(id uint, _ string) error {
			return update(m.db, id, map[string]any{"banned": false, "ban_reason": ""})
		},
		"kick": func(id uint, _ string) error {
			return update(m.db, id, map[string]any{"kick_seq": gorm.Expr("kick_seq + 1")})
		},
		"reset-quota": func(id uint, _ string) error {
			return m.db.Transaction(func(tx *gorm.DB) error {
				var limits store.Limits

				err := tx.Model(new(T)).Select("quota_reset", "quota_reset_day").Where("id = ?", id).Take(&limits).Error
				if err != nil {
					return err
				}

				now := time.Now().UTC()

				return update(tx, id, map[string]any{
					"quota_used_up":      0,
					"quota_used_down":    0,
					"quota_period_start": cmp.Or(store.PeriodStart(limits.QuotaReset, limits.QuotaResetDay, now), now),
				})
			})
		},
	}

	for name, do := range actions {
		rt.handle("POST "+path+"/{id}/"+name, func(w http.ResponseWriter, r *http.Request) error {
			id, err := pathID(r)
			if err != nil {
				return err
			}

			var in struct {
				Reason string `json:"reason"`
			}

			if err := decode(w, r, &in); err != nil {
				return err
			}

			if err := do(id, in.Reason); err != nil {
				return err
			}

			m.hub.Changed()

			return get(w, r)
		})
	}
}
