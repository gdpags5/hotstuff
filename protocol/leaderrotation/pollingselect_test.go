package leaderrotation

import (
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/relab/hotstuff"
)

// ms builds a time.Duration (an int64 count of nanoseconds) from fractional
// milliseconds, keeping the test tables readable.
func ms(n float64) time.Duration { return time.Duration(n * float64(time.Millisecond)) }

// javaSeed is the seed used by the Java reference tests; the expected winners
// below were computed independently in Python, so they cross-check the Go port.
const javaSeed = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

// sevenNodes: one prober (99) reporting seven targets. IDs 1-7 stand for the
// Java test's nodes A-G.
var sevenNodes = []RTTEntry{
	{99, 1, ms(10)}, {99, 2, ms(20)}, {99, 3, ms(30)}, {99, 4, ms(40)},
	{99, 5, ms(50)}, {99, 6, ms(60)}, {99, 7, ms(1000)},
}

// Targets 1-3 have three reports each; target 4 is fastest but has only two.
var minReportsEntries = []RTTEntry{
	{10, 1, ms(10)}, {11, 1, ms(10)}, {12, 1, ms(10)},
	{10, 2, ms(20)}, {11, 2, ms(20)}, {12, 2, ms(20)},
	{10, 3, ms(30)}, {11, 3, ms(30)}, {12, 3, ms(30)},
	{10, 4, ms(5)}, {11, 4, ms(5)},
}

// TestCandidates checks the median/threshold/minReports filtering (design:
// Selection rule, step 3; reviewer R1.1).
func TestCandidates(t *testing.T) {
	tests := []struct {
		name       string
		entries    []RTTEntry
		minReports int
		want       []hotstuff.ID
	}{
		// median 40 ms -> threshold 57.1 ms; mean would admit 6, no alpha would drop 5
		{"median over alpha", sevenNodes, 1, []hotstuff.ID{1, 2, 3, 4, 5}},
		{"self measurement ignored", []RTTEntry{
			{1, 1, 0}, {1, 2, ms(10)}, {3, 2, ms(10)}, {1, 3, ms(20)}, {2, 3, ms(20)},
		}, 1, []hotstuff.ID{2, 3}},
		{"single liar cannot change admission", []RTTEntry{
			{10, 2, ms(10)}, {11, 2, ms(10)}, {12, 2, ms(10000)},
			{10, 3, ms(20)}, {11, 3, ms(20)}, {12, 3, ms(20)},
			{10, 4, ms(900)}, {11, 4, ms(1000)}, {12, 4, ms(1)},
		}, 1, []hotstuff.ID{2, 3}},
		{"too few reports makes target ineligible", minReportsEntries, 3, []hotstuff.ID{1, 2}},
		{"lower minReports admits it", minReportsEntries, 2, []hotstuff.ID{1, 2, 4}},
		{"repeated pair: first entry wins", []RTTEntry{
			{10, 1, ms(10)}, {10, 1, ms(1000)}, {10, 2, ms(20)},
		}, 1, []hotstuff.ID{1, 2}},
		{"no entries", nil, 1, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Candidates(tt.entries, tt.minReports); !slices.Equal(got, tt.want) {
				t.Errorf("Candidates() = %v, want %v", got, tt.want)
			}
		})
	}
}

// TestSelectMatchesJavaVectors pins Select to values computed with the Java
// algorithm's hash (design: Selection rule, step 5; reviewer R2.2).
func TestSelectMatchesJavaVectors(t *testing.T) {
	// Python: int.from_bytes(sha256(f"{seed}:{view}".encode()).digest(), "big") % 5
	for _, tt := range []struct {
		view hotstuff.View
		want hotstuff.ID
	}{{7, 5}, {8, 4}, {9, 1}} {
		if got, ok := Select(javaSeed, tt.view, sevenNodes, 1, 1); !ok || got != tt.want {
			t.Errorf("view %d: got %d (ok=%v), want %d", tt.view, got, ok, tt.want)
		}
	}
}

// TestSelectBelowFloor checks the candidate floor (design: step 4; E2/R2.4).
func TestSelectBelowFloor(t *testing.T) {
	if _, ok := Select(javaSeed, 7, sevenNodes, 1, 6); ok { // 5 candidates < 6
		t.Error("Select() ok = true below the candidate floor")
	}
}

// TestSelectIgnoresEntryOrder: the outcome must not depend on the order of the
// entries when each (prober, target) pair occurs once, which is what the
// module passes (the codec voids a report that repeats a target). For a
// repeated pair the first entry wins, so there order does matter; see the
// "repeated pair: first entry wins" case of TestCandidates. The module also
// builds the entry list in a fixed order (by prober ID), so all replicas pass
// the same list anyway.
func TestSelectIgnoresEntryOrder(t *testing.T) {
	shuffled := slices.Clone(sevenNodes)
	rng := rand.New(rand.NewPCG(42, 0))
	rng.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
	if slices.Equal(shuffled, sevenNodes) {
		t.Fatal("shuffle did not change the order")
	}
	for v := hotstuff.View(0); v < 50; v++ {
		a, aok := Select(javaSeed, v, sevenNodes, 1, 1)
		b, bok := Select(javaSeed, v, shuffled, 1, 1)
		if a != b || aok != bok {
			t.Errorf("view %d: ordered (%d,%v) != shuffled (%d,%v)", v, a, aok, b, bok)
		}
	}
}

// TestSelectIsUniform checks the hash spreads leadership evenly over the
// candidates (no grindable bias; reviewer R2.2).
func TestSelectIsUniform(t *testing.T) {
	const views, k = 10000, 5
	counts := map[hotstuff.ID]int{}
	for v := hotstuff.View(0); v < views; v++ {
		id, ok := Select(javaSeed, v, sevenNodes, 1, 1)
		if !ok {
			t.Fatalf("view %d: no leader", v)
		}
		counts[id]++
	}
	if len(counts) != k {
		t.Fatalf("winners = %v, want exactly IDs 1-5", counts)
	}
	expected := float64(views) / k
	chi := 0.0
	for id := hotstuff.ID(1); id <= k; id++ {
		d := float64(counts[id]) - expected
		chi += d * d / expected
	}
	// 4 degrees of freedom, p = 0.001.
	if chi >= 18.467 {
		t.Errorf("chi-square = %.2f, want < 18.467 (counts %v)", chi, counts)
	}
}
