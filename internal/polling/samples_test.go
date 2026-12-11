// samples_test.go checks the median / expiry / ordering rules of Samples.
// Design: Measurement.

package polling

import (
	"testing"
	"time"

	"github.com/relab/hotstuff/protocol/leaderrotation"
)

var t0 = time.Unix(0, 0)

const maxAge = 10 * time.Second

// ms builds a time.Duration (an int64 count of nanoseconds) of n
// milliseconds, keeping the test tables readable.
func ms(n int) time.Duration { return time.Duration(n) * time.Millisecond }

// check compares a snapshot with the expected targets and RTTs.
func check(t *testing.T, got, want []leaderrotation.TargetRTT) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
}

// Only the last 5 of six samples count, so the leading 100ms is dropped.
func TestSnapshotMedianOfLastFive(t *testing.T) {
	s := NewSamples(maxAge)
	for _, v := range []int{100, 1, 2, 3, 4, 5} {
		s.Record(2, ms(v), t0)
	}
	check(t, s.Snapshot(t0), []leaderrotation.TargetRTT{{Target: 2, RTT: ms(3)}})
}

// An even count averages the two middle values.
func TestSnapshotEvenCount(t *testing.T) {
	s := NewSamples(maxAge)
	s.Record(2, ms(10), t0)
	s.Record(2, ms(20), t0)
	check(t, s.Snapshot(t0), []leaderrotation.TargetRTT{{Target: 2, RTT: ms(15)}})
}

// One nanosecond past maxAge expires a sample; the fresher peer remains.
func TestSnapshotDropsExpired(t *testing.T) {
	s := NewSamples(maxAge)
	s.Record(2, ms(10), t0)
	s.Record(3, ms(20), t0.Add(9*time.Second))
	check(t, s.Snapshot(t0.Add(maxAge+1)), []leaderrotation.TargetRTT{{Target: 3, RTT: ms(20)}})
}

// A sample exactly maxAge old is still valid.
func TestSnapshotKeepsExactlyMaxAge(t *testing.T) {
	s := NewSamples(maxAge)
	s.Record(2, ms(10), t0)
	check(t, s.Snapshot(t0.Add(maxAge)), []leaderrotation.TargetRTT{{Target: 2, RTT: ms(10)}})
}

// Output is ordered by target ID regardless of insertion order.
func TestSnapshotSortedByTarget(t *testing.T) {
	s := NewSamples(maxAge)
	for _, p := range []int{4, 2, 3} {
		s.Record(hotstuffID(p), ms(p), t0)
	}
	check(t, s.Snapshot(t0), []leaderrotation.TargetRTT{{Target: 2, RTT: ms(2)}, {Target: 3, RTT: ms(3)}, {Target: 4, RTT: ms(4)}})
}
