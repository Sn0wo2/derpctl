package manager

import (
	"github.com/prometheus/client_golang/prometheus"
	"gorm.io/gorm"

	"github.com/Sn0wo2/derpctl/internal/store"
)

type syncCollector struct {
	db      *gorm.DB
	success *prometheus.Desc
	errors  *prometheus.Desc
}

func newSyncCollector(db *gorm.DB) *syncCollector {
	return &syncCollector{
		db: db,
		success: prometheus.NewDesc("derpctl_sync_last_success_timestamp_seconds",
			"Unix time of the last successful sync of the source (0 when it never succeeded).", []string{"source"}, nil),
		errors: prometheus.NewDesc("derpctl_sync_errors",
			"1 when the last sync attempt of the source failed, else 0.", []string{"source"}, nil),
	}
}

func (c *syncCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.success

	ch <- c.errors
}

func (c *syncCollector) Collect(ch chan<- prometheus.Metric) {
	var sources []store.SyncSource
	if err := c.db.Select("name", "last_sync_at", "last_error").Find(&sources).Error; err != nil {
		ch <- prometheus.NewInvalidMetric(c.success, err)

		return
	}

	for _, s := range sources {
		var last, failed float64

		if s.LastSyncAt != nil {
			last = float64(s.LastSyncAt.Unix())
		}

		if s.LastError != "" {
			failed = 1
		}

		ch <- prometheus.MustNewConstMetric(c.success, prometheus.GaugeValue, last, s.Name)

		ch <- prometheus.MustNewConstMetric(c.errors, prometheus.GaugeValue, failed, s.Name)
	}
}
