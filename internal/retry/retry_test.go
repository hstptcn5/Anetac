package retry

import (
	"math"
	"net/http"
	"strconv"
	"testing"
	"time"
)

type fixedRandom struct{ value int64 }

func (f fixedRandom) Int64N(n int64) int64 { return min(f.value, n-1) }

func TestRetryClassificationAndJitter(t *testing.T) {
	for _, code := range []int{408, 425, 429, 500, 503, 599} {
		if !RetryableStatus(code) {
			t.Fatalf("%d should retry", code)
		}
	}
	for _, code := range []int{200, 302, 400, 401, 404} {
		if RetryableStatus(code) {
			t.Fatalf("%d should not retry", code)
		}
	}
	if got := FullJitter(time.Second, 5*time.Second, 4, fixedRandom{3 * int64(time.Second)}); got != 3*time.Second {
		t.Fatalf("unexpected jitter %s", got)
	}
	if got := FullJitter(time.Second, 5*time.Second, 99, fixedRandom{9 * int64(time.Second)}); got > 5*time.Second {
		t.Fatalf("jitter was not clamped: %s", got)
	}
}

func TestRetryAfter(t *testing.T) {
	now := time.Date(2026, 7, 30, 5, 0, 0, 0, time.UTC)
	tests := []struct {
		name  string
		value string
		clamp time.Duration
		want  time.Duration
		ok    bool
	}{
		{"zero", "0", time.Minute, 0, true},
		{"one second", "1", time.Minute, time.Second, true},
		{"configured maximum", "300", 5 * time.Minute, 5 * time.Minute, true},
		{"larger than maximum", "999", 30 * time.Second, 30 * time.Second, true},
		{"max int64 seconds", strconv.FormatInt(math.MaxInt64, 10), time.Hour, time.Hour, true},
		{"integer beyond uint64", "999999999999999999999999999999999999999", time.Hour, time.Hour, true},
		{"sub-second clamp", "1", 500 * time.Millisecond, 500 * time.Millisecond, true},
		{"invalid", "nonsense", time.Minute, 0, false},
		{"negative", "-1", time.Minute, 0, false},
		{"past date", now.Add(-time.Hour).Format(http.TimeFormat), time.Minute, 0, true},
		{"future date", now.Add(20 * time.Second).Format(http.TimeFormat), time.Minute, 20 * time.Second, true},
		{"far future date", "Fri, 31 Dec 9999 23:59:59 GMT", time.Hour, time.Hour, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := ParseRetryAfter(tt.value, now, tt.clamp)
			if ok != tt.ok || got != tt.want {
				t.Fatalf("ParseRetryAfter(%q) = %s, %v; want %s, %v",
					tt.value, got, ok, tt.want, tt.ok)
			}
			if got < 0 {
				t.Fatalf("negative delay %s", got)
			}
		})
	}
}

type boundCheckingRandom struct {
	t *testing.T
}

func (r boundCheckingRandom) Int64N(n int64) int64 {
	r.t.Helper()
	if n <= 0 {
		r.t.Fatalf("Int64N called with non-positive bound %d", n)
	}
	return n - 1
}

func TestFullJitterBoundaries(t *testing.T) {
	const nearMax = time.Duration(math.MaxInt64 - 1)
	tests := []struct {
		name          string
		base, maximum time.Duration
		attempt       int
		wantZero      bool
	}{
		{"zero base", 0, time.Second, 1, true},
		{"zero maximum", time.Second, 0, 1, true},
		{"zero attempt", time.Second, time.Minute, 0, true},
		{"one second", time.Second, time.Minute, 1, false},
		{"normal maximum", time.Second, 5 * time.Minute, 1000, false},
		{"near max duration", nearMax, nearMax, math.MaxInt, false},
		{"max duration", time.Duration(math.MaxInt64), time.Duration(math.MaxInt64), math.MaxInt, false},
		{"very high attempt", time.Nanosecond, time.Duration(math.MaxInt64), math.MaxInt, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := FullJitter(tt.base, tt.maximum, tt.attempt, boundCheckingRandom{t})
			if tt.wantZero {
				if got != 0 {
					t.Fatalf("FullJitter() = %s, want zero", got)
				}
				return
			}
			if got < 0 || got > tt.maximum {
				t.Fatalf("FullJitter() = %s outside [0,%s]", got, tt.maximum)
			}
		})
	}
}
