// This file is the pure selection core of PoLLiNg, a latency-based leader
// rotation policy for chained HotStuff. It implements the "Selection rule"
// steps 3-5 of the design (docs/superpowers/specs/2026-12-11-polling-hotstuff-design.md
// in the blockchain-polling repo): median RTT per target, a threshold of
// median/alpha, a candidate floor, and a SHA-256 pick.
//
// It only chooses WHO leads. Agreement on blocks still comes from chained
// HotStuff (reviewers E1 / R2.1). The functions are pure (no clock, network or
// shared state), so every correct replica fed the same reports computes the
// same leader. That determinism is what makes the rule safe to run without
// any extra coordination.

package leaderrotation

import (
	"crypto/sha256"
	"math/big"
	"slices"
	"strconv"
	"time"

	"github.com/relab/hotstuff"
)

// alpha is the admission ratio of the Java reference: a target is a candidate
// when its RTT <= (median of medians) / alpha. 0.7 admits nodes up to ~1.43x
// the typical latency.
const alpha = 0.7

// RTTEntry is one round-trip-time measurement: Prober measured Target.
// Go idiom: a struct is a plain value type (like a Java record). time.Duration
// is an int64 count of nanoseconds, so it supports ordinary arithmetic.
type RTTEntry struct {
	Prober, Target hotstuff.ID
	RTT            time.Duration
}

// median returns the median of a non-empty, sorted slice: the middle value for
// an odd count, the mean of the two middle values for an even count.
func median(sorted []time.Duration) time.Duration {
	n := len(sorted)
	if n%2 == 1 {
		return sorted[n/2]
	}
	return (sorted[n/2-1] + sorted[n/2]) / 2
}

// Candidates returns the replicas eligible to lead, in ascending ID order
// (design: Selection rule, step 3; reviewers R1.1, R1.3, R2.3).
//
// Rule: (1) drop self-measurements (prober == target) so a node cannot vouch
// for itself; (2) for a repeated (prober, target) pair keep the first entry
// (duplicates inside one report are rejected earlier, by the codec); (3) take
// the per-target median, which a minority of liars cannot move; (4) targets
// with fewer than minReports reports are ineligible; (5) threshold = median of
// the eligible medians / alpha; (6) keep targets whose median is <= threshold.
// Every replica derives the threshold itself from many probers' reports, so no
// single node controls it (R2.3).
func Candidates(entries []RTTEntry, minReports int) []hotstuff.ID {
	type pair struct{ prober, target hotstuff.ID }
	seen := make(map[pair]bool)
	byTarget := make(map[hotstuff.ID][]time.Duration) // map: Java's HashMap
	for _, e := range entries {
		p := pair{e.Prober, e.Target}
		if e.Prober == e.Target || seen[p] {
			continue
		}
		seen[p] = true
		byTarget[e.Target] = append(byTarget[e.Target], e.RTT)
	}

	// Per-target median over eligible targets only. Map iteration order is
	// random in Go, but we sort below, so the result never depends on it.
	medians := make(map[hotstuff.ID]time.Duration)
	var all []time.Duration
	for target, rtts := range byTarget {
		if len(rtts) < minReports {
			continue
		}
		slices.Sort(rtts)
		m := median(rtts)
		medians[target] = m
		all = append(all, m)
	}
	if len(all) == 0 {
		return nil
	}
	slices.Sort(all)
	// Compare in float64 nanoseconds, matching Java's double arithmetic.
	threshold := float64(median(all)) / alpha

	var out []hotstuff.ID
	for target, m := range medians {
		if float64(m) <= threshold {
			out = append(out, target)
		}
	}
	slices.Sort(out) // ascending ID: the index below must mean the same everywhere
	return out
}

// Select picks the leader for view (design: Selection rule, steps 4-5).
//
// Go idiom: it returns two values; callers write `id, ok := Select(...)`.
// ok is false (and id meaningless) when fewer than minCandidates replicas
// qualify. The caller then falls back to round-robin (step 4; E2 / R2.4),
// so a thin or manipulated sample cannot hand leadership to a tiny set.
//
// The pick is candidates[SHA-256(seed ":" view) mod k], k = len(candidates).
// The seed is a fixed shared random value, NOT a block hash, so a proposer
// cannot grind its block to steer the choice (R2.2). The 256-bit digest is
// read as a big-endian integer, as in the Java reference.
func Select(seed string, view hotstuff.View, entries []RTTEntry, minReports, minCandidates int) (hotstuff.ID, bool) {
	cands := Candidates(entries, minReports)
	if len(cands) == 0 || len(cands) < minCandidates {
		return 0, false
	}
	digest := sha256.Sum256([]byte(seed + ":" + strconv.FormatUint(uint64(view), 10)))
	idx := new(big.Int).Mod(new(big.Int).SetBytes(digest[:]), big.NewInt(int64(len(cands))))
	return cands[idx.Int64()], true
}
