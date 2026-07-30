package observability

import (
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"

	"github.com/hstptcn5/Anetac/internal/model"
)

type Metrics struct {
	mu       sync.Mutex
	counters map[metricKey]float64
	sums     map[metricKey]float64
	counts   map[metricKey]uint64
	workers  int
}

type metricKey struct {
	name   string
	labels string
}

func New(workers int) *Metrics {
	return &Metrics{
		counters: make(map[metricKey]float64),
		sums:     make(map[metricKey]float64),
		counts:   make(map[metricKey]uint64),
		workers:  workers,
	}
}

func (m *Metrics) Add(name string, value float64, labels ...string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.counters[key(name, labels...)] += value
}

func (m *Metrics) ObserveDelivery(destination string, seconds float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key("anetac_delivery_duration_seconds", "destination", destination)
	m.sums[k] += seconds
	m.counts[k]++
}

func (m *Metrics) WritePrometheus(w io.Writer, c model.Counts) {
	m.mu.Lock()
	defer m.mu.Unlock()
	keys := make([]metricKey, 0, len(m.counters))
	for k := range m.counters {
		keys = append(keys, k)
	}
	sortMetricKeys(keys)
	for _, k := range keys {
		fmt.Fprintf(w, "%s%s %g\n", k.name, k.labels, m.counters[k])
	}
	durationKeys := make([]metricKey, 0, len(m.sums))
	for k := range m.sums {
		durationKeys = append(durationKeys, k)
	}
	sortMetricKeys(durationKeys)
	for _, k := range durationKeys {
		fmt.Fprintf(w, "%s_sum%s %g\n", k.name, k.labels, m.sums[k])
		fmt.Fprintf(w, "%s_count%s %d\n", k.name, k.labels, m.counts[k])
	}
	for _, gauge := range []struct {
		status string
		value  int64
	}{
		{"pending", c.Pending},
		{"processing", c.Processing},
		{"delivered", c.Delivered},
		{"dead", c.Dead},
	} {
		fmt.Fprintf(w, "anetac_outbox_events%s %d\n",
			formatLabels("status", gauge.status), gauge.value)
	}
	fmt.Fprintf(w, "anetac_oldest_pending_age_seconds %g\n", c.OldestPendingAgeSeconds)
	fmt.Fprintf(w, "anetac_configured_workers %d\n", m.workers)
}

func key(name string, labels ...string) metricKey {
	return metricKey{name: name, labels: formatLabels(labels...)}
}

func formatLabels(labels ...string) string {
	if len(labels) == 0 {
		return ""
	}
	var b strings.Builder
	b.WriteByte('{')
	for i := 0; i+1 < len(labels); i += 2 {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(labels[i])
		b.WriteString(`="`)
		b.WriteString(escapeLabelValue(labels[i+1]))
		b.WriteByte('"')
	}
	b.WriteByte('}')
	return b.String()
}

func escapeLabelValue(value string) string {
	value = strings.ReplaceAll(value, `\`, `\\`)
	value = strings.ReplaceAll(value, "\n", `\n`)
	return strings.ReplaceAll(value, `"`, `\"`)
}

func sortMetricKeys(keys []metricKey) {
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].name != keys[j].name {
			return keys[i].name < keys[j].name
		}
		return keys[i].labels < keys[j].labels
	})
}
