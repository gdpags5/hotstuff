// samples.go stores the recent round-trip times (RTTs) this replica measured to
// each peer and condenses them into one number per peer for the signed report.
//
// Design: Measurement. Each replica pings every other replica, keeps recent RTT
// samples, and reports the median of the last 5. Samples older than maxAge
// (2R in the design, answering E2 / R2.4) are ignored so a peer that went silent
// or faulty stops influencing leader selection.

package polling

import (
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/relab/hotstuff"
	"github.com/relab/hotstuff/protocol/leaderrotation"
)

// medianWindow is how many of the newest unexpired samples feed the median.
// The median (rather than the mean) keeps a single outlier ping from moving
// the reported value (R1.1: sampling must resist manipulation).
const medianWindow = 5

// sample is one measured RTT and the moment it was taken.
// time.Duration is an int64 count of nanoseconds, so it can be compared and
// sorted like a number.
type sample struct {
	rtt time.Duration
	at  time.Time
}

// Samples is the per-peer store of recent RTT measurements.
// The prober goroutines write to it while the report builder reads it, so every
// access takes mu (like synchronized in Java; Lock/Unlock are explicit).
type Samples struct {
	mu     sync.Mutex
	maxAge time.Duration
	// byPeer maps a peer ID to its samples, oldest first. A Go map's zero value
	// for a missing key is a nil slice, which append handles fine.
	byPeer map[hotstuff.ID][]sample
}

// NewSamples creates an empty store whose samples expire after maxAge.
func NewSamples(maxAge time.Duration) *Samples {
	return &Samples{maxAge: maxAge, byPeer: make(map[hotstuff.ID][]sample)}
}

// Record stores one RTT measured to peer at time at.
// Only the newest medianWindow samples per peer are kept, because older ones can
// never be among the last 5.
// ponytail: assumes samples arrive in time order (the prober records "now"), so
// trimming by count equals trimming by age; out-of-order input would need a
// sorted insert.
func (s *Samples) Record(peer hotstuff.ID, rtt time.Duration, at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock() // defer runs Unlock when Record returns, like a finally block
	list := append(s.byPeer[peer], sample{rtt: rtt, at: at})
	if len(list) > medianWindow {
		list = list[len(list)-medianWindow:] // slice expression: drop the oldest entries
	}
	s.byPeer[peer] = list
}

// Snapshot returns, for every peer with at least one unexpired sample, the
// median RTT of its last 5 unexpired samples, ordered by ascending target ID so
// the report is deterministic. A sample is expired when now-at > maxAge, so a
// sample exactly maxAge old is still kept. Peers with nothing fresh are omitted
// rather than reported as 0, so a silent peer is never mistaken for a fast one.
func (s *Samples) Snapshot(now time.Time) []leaderrotation.TargetRTT {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []leaderrotation.TargetRTT
	for peer, list := range s.byPeer {
		var fresh []time.Duration
		for _, sm := range list {
			if now.Sub(sm.at) <= s.maxAge {
				fresh = append(fresh, sm.rtt)
			}
		}
		if len(fresh) == 0 {
			continue
		}
		out = append(out, leaderrotation.TargetRTT{Target: peer, RTT: median(fresh)})
	}
	// Map iteration order is random in Go, so sort to make the output stable.
	sort.Slice(out, func(i, j int) bool { return out[i].Target < out[j].Target })
	return out
}

// median returns the middle value of v; for an even count it is the mean of the
// two middle values. v must be non-empty. It sorts a copy, leaving v untouched.
func median(v []time.Duration) time.Duration {
	c := slices.Clone(v)
	slices.Sort(c)
	n := len(c)
	if n%2 == 1 {
		return c[n/2]
	}
	return (c[n/2-1] + c[n/2]) / 2
}
