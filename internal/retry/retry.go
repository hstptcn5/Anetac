package retry

import (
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
	if base <= 0 || max <= 0 || attempt <= 0 || r == nil {
		return 0
	}
	capDuration := min(base, max)
	steps := attempt - 1
	if steps > 63 {
		steps = 63
	}
	for range steps {
		if capDuration >= max {
			break
		}
		if capDuration > max-capDuration {
			capDuration = max
			break
		}
		capDuration += capDuration
	}
	bound := int64(capDuration)
	const maxInt64 = int64(^uint64(0) >> 1)
	if bound == maxInt64 {
		// Int64N cannot represent maxInt64+1. Excluding the single upper endpoint
		// preserves practical full-jitter behavior without overflowing the bound.
		return time.Duration(r.Int64N(bound))
	}
	return time.Duration(r.Int64N(bound + 1))
}

func ParseRetryAfter(value string, now time.Time, clamp time.Duration) (time.Duration, bool) {
	value = strings.TrimSpace(value)
	if isDecimal(value) {
		if clamp <= 0 {
			return 0, true
		}
		seconds, err := strconv.ParseUint(value, 10, 64)
		if err != nil {
			// A syntactically valid delta-seconds value can only fail here by
			// exceeding uint64. Such a delay is necessarily above any Duration.
			return clamp, true
		}
		if seconds == 0 {
			return 0, true
		}
		maxWholeSeconds := uint64(clamp / time.Second)
		if seconds > maxWholeSeconds {
			return clamp, true
		}
		delay := time.Duration(seconds) * time.Second
		return min(delay, clamp), true
	}
	when, err := http.ParseTime(value)
	if err != nil {
		return 0, false
	}
	delay := when.Sub(now)
	if delay < 0 {
		delay = 0
	}
	if clamp <= 0 {
		return 0, true
	}
	return min(delay, clamp), true
}

func isDecimal(value string) bool {
	if value == "" {
		return false
	}
	for _, r := range value {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}
