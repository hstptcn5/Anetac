package observability

import (
	"bytes"
	"strconv"
	"strings"
	"testing"

	"github.com/hstptcn5/Anetac/internal/model"
)

func TestPrometheusOutput(t *testing.T) {
	metrics := New(4)
	metrics.Add("anetac_delivery_attempts_total", 2,
		"destination", "demo", "outcome", "delivered")
	metrics.Add("anetac_events_dead_total", 1,
		"destination", "quoted\"\\\nvalue", "reason", "http_4xx")
	metrics.ObserveDelivery("demo", 0.25)
	metrics.ObserveDelivery("demo", 0.75)

	var output bytes.Buffer
	metrics.WritePrometheus(&output, model.Counts{
		Pending: 3, Processing: 2, Delivered: 7, Dead: 1,
		OldestPendingAgeSeconds: 12.5,
	})

	want := strings.Join([]string{
		`anetac_delivery_attempts_total{destination="demo",outcome="delivered"} 2`,
		`anetac_events_dead_total{destination="quoted\"\\\nvalue",reason="http_4xx"} 1`,
		`anetac_delivery_duration_seconds_sum{destination="demo"} 1`,
		`anetac_delivery_duration_seconds_count{destination="demo"} 2`,
		`anetac_outbox_events{status="pending"} 3`,
		`anetac_outbox_events{status="processing"} 2`,
		`anetac_outbox_events{status="delivered"} 7`,
		`anetac_outbox_events{status="dead"} 1`,
		`anetac_oldest_pending_age_seconds 12.5`,
		`anetac_configured_workers 4`,
		"",
	}, "\n")
	if output.String() != want {
		t.Fatalf("Prometheus output mismatch\n--- got ---\n%s--- want ---\n%s", output.String(), want)
	}
	assertPrometheusTextShape(t, output.String())
}

func assertPrometheusTextShape(t *testing.T, text string) {
	t.Helper()
	for lineNumber, line := range strings.Split(strings.TrimSpace(text), "\n") {
		space := strings.LastIndexByte(line, ' ')
		if space <= 0 || space == len(line)-1 {
			t.Fatalf("line %d is not a metric sample: %q", lineNumber+1, line)
		}
		if _, err := strconv.ParseFloat(line[space+1:], 64); err != nil {
			t.Fatalf("line %d has invalid sample value: %q", lineNumber+1, line)
		}
		metric := line[:space]
		if strings.Contains(metric, "}_sum") || strings.Contains(metric, "}_count") {
			t.Fatalf("line %d places a metric suffix after labels: %q", lineNumber+1, line)
		}
		if strings.Count(metric, "{") != strings.Count(metric, "}") ||
			unescapedQuoteCount(metric)%2 != 0 {
			t.Fatalf("line %d has malformed labels: %q", lineNumber+1, line)
		}
	}
}

func unescapedQuoteCount(value string) int {
	count := 0
	escaped := false
	for _, r := range value {
		if escaped {
			escaped = false
			continue
		}
		if r == '\\' {
			escaped = true
			continue
		}
		if r == '"' {
			count++
		}
	}
	return count
}
