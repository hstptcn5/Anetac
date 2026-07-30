package retry

import (
	"math"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type Random interface {
	Int64N(n int64) int64
}

type Source struct{}

func (Source) Int64N(n int64) int64 { return rand.Int64N(n) }

func RetryableStatus(code int) bool {
	return code == http.StatusRequestTimeout ||
		code == http.StatusTooEarly ||
		code == http.StatusTooManyRequests ||
		code >= 500
}

func FullJitter(base, max time.Duration, attempt int, r Random) time.Duration {
	if base <= 0 || max <= 0 || attempt <= 0 {
		return 0
	}
	shift := min(attempt-1, 62)
	capNS := float64(base) * math.Pow(2, float64(shift))
	if capNS > float64(max) {
		capNS = float64(max)
	}
	capDuration := time.Duration(capNS)
	if capDuration <= 0 {
		capDuration = max
	}
	return time.Duration(r.Int64N(int64(capDuration) + 1))
}

func ParseRetryAfter(value string, now time.Time, clamp time.Duration) (time.Duration, bool) {
	value = strings.TrimSpace(value)
	if seconds, err := strconv.ParseInt(value, 10, 64); err == nil && seconds >= 0 {
		return min(time.Duration(seconds)*time.Second, clamp), true
	}
	when, err := http.ParseTime(value)
	if err != nil {
		return 0, false
	}
	delay := when.Sub(now)
	if delay < 0 {
		delay = 0
	}
	return min(delay, clamp), true
}
