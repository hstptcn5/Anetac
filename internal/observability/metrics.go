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
	counters map[string]float64
	sums     map[string]float64
	counts   map[string]uint64
	workers  int
}

func New(workers int) *Metrics {
	return &Metrics{
		counters: make(map[string]float64),
		sums:     make(map[string]float64),
		counts:   make(map[string]uint64),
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
	keys := make([]string, 0, len(m.counters))
	for k := range m.counters {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Fprintf(w, "%s %g\n", k, m.counters[k])
	}
	durationKeys := make([]string, 0, len(m.sums))
	for k := range m.sums {
		durationKeys = append(durationKeys, k)
	}
	sort.Strings(durationKeys)
	for _, k := range durationKeys {
		fmt.Fprintf(w, "%s_sum %g\n", k, m.sums[k])
		fmt.Fprintf(w, "%s_count %d\n", k, m.counts[k])
	}
	for status, value := range map[string]int64{
		"pending": c.Pending, "processing": c.Processing,
		"delivered": c.Delivered, "dead": c.Dead,
	} {
		fmt.Fprintf(w, "anetac_outbox_events{status=%q} %d\n", status, value)
	}
	fmt.Fprintf(w, "anetac_oldest_pending_age_seconds %g\n", c.OldestPendingAgeSeconds)
	fmt.Fprintf(w, "anetac_configured_workers %d\n", m.workers)
}

func key(name string, labels ...string) string {
	if len(labels) == 0 {
		return name
	}
	var b strings.Builder
	b.WriteString(name)
	b.WriteByte('{')
	for i := 0; i+1 < len(labels); i += 2 {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `%s=%q`, labels[i], labels[i+1])
	}
	b.WriteByte('}')
	return b.String()
}
