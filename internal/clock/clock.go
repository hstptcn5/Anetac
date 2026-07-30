package clock

import "time"

// Clock makes lease and retry behavior deterministic in tests.
type Clock interface {
	Now() time.Time
}

type Real struct{}

func (Real) Now() time.Time { return time.Now().UTC() }

type Fixed struct {
	Time time.Time
}

func (f *Fixed) Now() time.Time { return f.Time }
func (f *Fixed) Advance(d time.Duration) {
	f.Time = f.Time.Add(d)
}
