package retry

import (
	"net/http"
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
	if got, ok := ParseRetryAfter("12", now, time.Minute); !ok || got != 12*time.Second {
		t.Fatalf("seconds: %s %v", got, ok)
	}
	date := now.Add(20 * time.Second).Format(http.TimeFormat)
	if got, ok := ParseRetryAfter(date, now, time.Minute); !ok || got != 20*time.Second {
		t.Fatalf("date: %s %v", got, ok)
	}
	if _, ok := ParseRetryAfter("nonsense", now, time.Minute); ok {
		t.Fatal("invalid Retry-After was accepted")
	}
	if got, ok := ParseRetryAfter("999", now, 30*time.Second); !ok || got != 30*time.Second {
		t.Fatalf("clamp: %s %v", got, ok)
	}
}
