package manager

import (
	"encoding/json"
	"strings"
	"time"
)

type optional[T any] struct {
	set   bool
	value *T
}

func (o *optional[T]) UnmarshalJSON(b []byte) error {
	o.set = true

	if s := string(b); s == "null" || s == `""` {
		o.value = nil

		return nil
	}

	o.value = new(T)

	return json.Unmarshal(b, o.value)
}

func assign[T any](dst, src *T) {
	if src != nil {
		*dst = *src
	}
}

func toUTC(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}

	utc := t.UTC()

	return &utc
}

func pluck[T, K any](items []T, key func(T) K) []K {
	out := make([]K, len(items))
	for i, it := range items {
		out[i] = key(it)
	}

	return out
}

func countBy[T any, K comparable](items []T, key func(T) K) map[K]int {
	counts := map[K]int{}
	for _, it := range items {
		counts[key(it)]++
	}

	return counts
}

func trimList(in []string) []string {
	if in == nil {
		return nil
	}

	out := make([]string, 0, len(in))

	for _, s := range in {
		if s = strings.TrimSpace(s); s != "" {
			out = append(out, s)
		}
	}

	return out
}
