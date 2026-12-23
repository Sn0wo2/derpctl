package utils

import (
	"cmp"
	"strconv"
	"strings"

	"github.com/prometheus/client_golang/prometheus"
)

type Prom struct{}

func (Prom) Emit(ch chan<- prometheus.Metric, desc *prometheus.Desc, kind prometheus.ValueType, value float64, labels ...string) {
	ch <- prometheus.MustNewConstMetric(desc, kind, value, labels...)
}

func (Prom) UniqueLabel(taken map[string]struct{}, name string, id uint) string {
	suffix := "#" + strconv.FormatUint(uint64(id), 10)

	label := cmp.Or(strings.ToValidUTF8(name, ""), suffix)
	for {
		if _, dup := taken[label]; !dup {
			taken[label] = struct{}{}

			return label
		}

		label += suffix
	}
}
