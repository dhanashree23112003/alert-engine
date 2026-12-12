package stats

import (
	"testing"
	"time"
)

func TestBucketsCoverTheirDurations(t *testing.T) {
	previous := -1
	for v := time.Duration(0); v < time.Hour; v += v/20 + time.Microsecond {
		b := bucket(v)
		if b < previous {
			t.Fatalf("%v is in bucket %d, after a shorter one in %d", v, b, previous)
		}
		if v > 0 && bucket(upper(b)) != b || upper(b) < v.Truncate(time.Microsecond) || upper(b) > v+v/16+time.Microsecond {
			t.Fatalf("%v is in bucket %d, which ends at %v", v, b, upper(b))
		}
		previous = b
	}
	if b := bucket(1<<63 - 1); b >= len(histogram{}.buckets) {
		t.Errorf("the longest duration is in bucket %d", b)
	}
}

func TestPercentilesForgetOldDurations(t *testing.T) {
	var l Latency
	if l.Percentiles() != nil {
		t.Error("percentiles of nothing")
	}
	now := time.Unix(1000, 0)
	for i := range 100 {
		l.Observe(now, time.Duration(i+1)*time.Millisecond)
	}
	p := l.Percentiles()
	if p.P50 < 50 || p.P50 > 53.2 || p.P99 < 99 || p.P99 > 100 || p.Max != 100 || p.Count != 100 {
		t.Errorf("got %+v", p)
	}
	l.Observe(now.Add(window), time.Millisecond)
	if p := l.Percentiles(); p.Count != 101 {
		t.Errorf("%d durations right after a window, want 101", p.Count)
	}
	l.Observe(now.Add(3*window), time.Millisecond)
	if p := l.Percentiles(); p.Count != 1 || p.Max != 1 {
		t.Errorf("got %+v, want only the new duration", p)
	}
}

func TestRateCountsWholeSeconds(t *testing.T) {
	var r Rate
	for i := range int64(20) {
		r.add(time.Unix(1000+i, 0), 10)
	}
	if got := r.PerSecond(time.Unix(1020, 0)); got != 10 {
		t.Errorf("%v a second, want 10", got)
	}
	if got := r.PerSecond(time.Unix(1030, 0)); got != 0 {
		t.Errorf("%v a second after a pause, want 0", got)
	}
}
