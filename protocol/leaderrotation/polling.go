// This file is the PoLLiNg leader-rotation module for chained HotStuff. It
// implements "Selection rule" steps 1-2 of the design
// (docs/superpowers/specs/2026-12-11-polling-hotstuff-design.md in the
// blockchain-polling repo) and wires steps 3-5 (pollingselect.go) to the
// committed chain: it collects the signed RTT reports that committed blocks
// carry, keeps each prober's newest (highest signed Seq) report, and asks
// Select for the leader.
//
// It only picks WHO leads a view. Agreement, commit and view change are still
// chained HotStuff's, so its safety proof applies unchanged (reviewers E1 /
// R2.1). Whenever the shared state is not usable (start-up, stalled commits,
// too few candidates) it returns round-robin, which needs no shared state
// (reviewers E2 / R2.4).

package leaderrotation

import (
	"maps"
	"slices"
	"strconv"
	"sync"

	"github.com/relab/hotstuff"
	"github.com/relab/hotstuff/core"
	"github.com/relab/hotstuff/core/logging"
)

// NamePolling is the value of --leader-rotation that selects this module.
const NamePolling = "polling"

// PollingOptions are the tunable parameters of the module.
type PollingOptions struct {
	// MinReports is the least number of reports about a target before the
	// target is eligible (design: minReports). Zero means the default 2f+1.
	MinReports int
}

// BlockSource is the part of the blockchain the module needs. LocalGet only
// consults the local cache and never blocks on a network fetch, which is why
// the module must not use Get (design: Selection rule, step 2). Go idiom: an
// interface is satisfied implicitly by any type with these methods, so
// *blockchain.Blockchain qualifies without declaring it.
type BlockSource interface {
	LocalGet(hotstuff.Hash) (*hotstuff.Block, bool)
}

// CommittedSource yields the newest committed block; *protocol.ViewStates
// satisfies it.
type CommittedSource interface {
	CommittedBlock() *hotstuff.Block
}

// Polling is the PoLLiNg leader-rotation module.
type Polling struct {
	chainLength int
	blocks      BlockSource
	committed   CommittedSource
	config      *core.RuntimeConfig
	verifier    Verifier
	logger      logging.Logger
	minReports  int

	// mu guards the fold state and the counters below. GetLeader may be
	// called from several goroutines (Go's lightweight threads), and Go maps
	// are not thread-safe.
	mu sync.Mutex
	// newest holds, per prober, its committed report with the highest Seq.
	newest map[hotstuff.ID]proberReport
	// folded says whether lastFolded holds a real block hash yet. A Hash is
	// a fixed-size byte array, a value type that cannot be nil (its zero
	// value is all zero bytes), so this flag does the job of Java's null
	// check for "nothing folded yet".
	folded     bool
	lastFolded hotstuff.Hash // hash of the newest block already folded in
	// stats counts views by how their leader was chosen (see count);
	// lastCounted is the highest view counted so far.
	stats       PollingStats
	lastCounted hotstuff.View
}

// PollingStats tells how often PoLLiNg actually chose the leader, so an
// experiment can report PoLLiNg's share of the views (final review I4). Each
// view is counted once, at the first GetLeader call for it.
type PollingStats struct {
	// Views is the number of views counted.
	Views int
	// Polling is the number of views whose leader came from the PoLLiNg
	// pick (Selection rule steps 2-5).
	Polling int
	// Fallback counts the round-robin views by reason: startup, small-view,
	// not-steady, missing-block or below-floor (the same words as the debug
	// log). Go idiom: a map is Java's HashMap; a reason never seen is absent.
	Fallback map[string]int
	// FirstPollingView is the first view led by a PoLLiNg pick, or 0 if none.
	// The views before it are the warm-up: reports not yet committed.
	FirstPollingView hotstuff.View
	// SinceFirstPolling is the number of views counted from FirstPollingView
	// on, so Polling / SinceFirstPolling is PoLLiNg's share after the warm-up.
	SinceFirstPolling int
}

// proberReport is one prober's report as kept by fold: its signed sequence
// number and its entries. Go idiom: []RTTEntry is a slice, a growable view
// of an array (Go's counterpart of Java's ArrayList); append adds to it.
type proberReport struct {
	seq     uint64
	entries []RTTEntry
}

// NewPolling creates the module. chainLength is the consensus chain length L
// (3 for chained HotStuff). verifier checks the report signatures. A
// MinReports of zero or less selects the default 2f+1, resolved per call.
func NewPolling(
	chainLength int,
	blocks BlockSource,
	committed CommittedSource,
	config *core.RuntimeConfig,
	verifier Verifier,
	logger logging.Logger,
	opts PollingOptions,
) *Polling {
	// Do not read config here: in production the module is built before the
	// replicas are added to the configuration, so ReplicaCount() is still 0.
	// The default (opts.MinReports <= 0) is resolved in GetLeader.
	return &Polling{
		chainLength: chainLength,
		blocks:      blocks,
		committed:   committed,
		config:      config,
		verifier:    verifier,
		logger:      logger,
		minReports:  opts.MinReports,
		newest:      make(map[hotstuff.ID]proberReport),
	}
}

// GetLeader returns the leader of view v from committed state alone, so every
// correct replica computes the same answer (design goal 4), and counts the
// view for Stats.
//
// It takes p.mu once, here, for the whole call. Go's sync.Mutex is not
// reentrant (unlike Java's synchronized): a goroutine that locks it again
// while holding it blocks forever. So choose, fold, entries and count never
// lock; they rely on GetLeader holding the lock.
func (p *Polling) GetLeader(v hotstuff.View) hotstuff.ID {
	p.mu.Lock()
	defer p.mu.Unlock() // defer: runs when the function returns (Java finally)
	leader, reason := p.choose(v)
	p.count(v, reason)
	return leader
}

// choose applies Selection rule steps 1-5 for view v. It returns the leader
// and the fallback reason, or "" when the PoLLiNg pick was used. The caller
// must hold p.mu.
func (p *Polling) choose(v hotstuff.View) (hotstuff.ID, string) {
	n := p.config.ReplicaCount()
	fallback := func(reason string) (hotstuff.ID, string) {
		p.logger.Debugf("polling: view=%d fallback=round-robin reason=%s", v, reason)
		return ChooseRoundRobin(v, n), reason
	}

	// Step 1, steady-state check. C is the newest committed block. Every
	// caller of GetLeader(v) runs before view v's own commit, so in steady
	// state C is at view v-L-1 (Carousel checks v-L, which never holds; the
	// design's Constraints section explains the off-by-one).
	c := p.committed.CommittedBlock()
	if c == nil || c.QuorumCert().Signature() == nil {
		return fallback("startup") // no committed chain yet
	}
	// Views are unsigned: guard BEFORE subtracting, or v-L-1 would wrap
	// around to a huge number instead of going negative.
	l := uint64(p.chainLength)
	if uint64(v) < l+2 {
		return fallback("small-view")
	}
	if uint64(c.View()) != uint64(v)-l-1 {
		return fallback("not-steady") // commits stalled; no shared state
	}

	// Step 2, collect reports from the committed chain.
	if !p.fold(c) {
		return fallback("missing-block")
	}
	entries := p.entries()

	// Steps 3-5. The seed is the fixed shared one, not a block hash, so a
	// proposer cannot grind it (reviewer R2.2). The floor 2f+1 (step 4)
	// keeps honest replicas a majority of the candidates.
	seed := strconv.FormatInt(p.config.SharedRandomSeed(), 10)
	floor := 2*hotstuff.NumFaulty(n) + 1
	// Default minReports is 2f+1 with f = floor((n-1)/3): the median of 2f+1
	// reports lies within the honest values (reviewer R1.1). Resolved here,
	// from the same n as the floor, because n is only known after start-up.
	minReports := p.minReports
	if minReports <= 0 {
		minReports = floor
	}
	// Go idiom: Select returns two results; ok says whether leader is usable
	// (where Java would return null or throw). The same "value, ok" pattern
	// appears below for map lookups and cache reads.
	leader, ok := Select(seed, v, entries, minReports, floor)
	if !ok {
		return fallback("below-floor")
	}
	p.logger.Debugf("polling: view=%d candidates=%v leader=%d", v, Candidates(entries, minReports), leader)
	return leader, ""
}

// count records how view v's leader was chosen (reason "" = PoLLiNg pick).
// Several modules ask for the same view's leader (the vote aggregator, the
// synchronizer, the voter), so only the first call for a view counts. Calls
// arrive in view order, so remembering the highest view counted is enough;
// a call for a view at or below it is a repeat and is skipped. The caller
// must hold p.mu.
//
// ponytail: a view first asked about after a higher one (not seen in
// chained HotStuff runs) is not counted at all; an exact count would need a
// set of counted views.
func (p *Polling) count(v hotstuff.View, reason string) {
	if v <= p.lastCounted {
		return
	}
	p.lastCounted = v
	p.stats.Views++
	if reason == "" {
		p.stats.Polling++
		if p.stats.FirstPollingView == 0 {
			p.stats.FirstPollingView = v
		}
	} else {
		if p.stats.Fallback == nil {
			p.stats.Fallback = make(map[string]int)
		}
		p.stats.Fallback[reason]++
	}
	if p.stats.FirstPollingView != 0 {
		p.stats.SinceFirstPolling++
	}
}

// Stats returns a copy of the view counters (see PollingStats). The worker
// logs them in its per-replica summary when the replica stops.
func (p *Polling) Stats() PollingStats {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.stats                        // copies the struct, but the map inside is shared...
	s.Fallback = maps.Clone(s.Fallback) // ...so copy the map too
	return s
}

// fold brings the newest-report map up to date with committed block c, and
// reports false (leaving the state untouched) if a needed block is missing
// from the local cache. The caller must hold p.mu.
//
// Incremental: it walks parent links from c back to the last folded block and
// folds only the blocks in between, oldest first. If the walk reaches genesis
// without meeting the last folded block, the old state does not belong to
// this chain, so everything is refolded from scratch.
//
// Stated limitation (final review M6): reports never expire here. A prober
// that crashes keeps its last committed report, which goes on counting
// toward minReports for the targets it listed. That helps liveness (the
// live replicas it measured stay eligible) at the price of a stale opinion
// that the median absorbs. A crashed TARGET still drops out: the live
// probers stop listing it within 2R (design: Measurement).
func (p *Polling) fold(c *hotstuff.Block) bool {
	genesis := hotstuff.GetGenesis().Hash()
	var pending []*hotstuff.Block // newest first while walking
	reached := false
	for cur := c; ; {
		if p.folded && cur.Hash() == p.lastFolded {
			reached = true
			break
		}
		if cur.Hash() == genesis {
			break // genesis carries no reports
		}
		pending = append(pending, cur)
		if cur.Parent() == genesis {
			break
		}
		parent, ok := p.blocks.LocalGet(cur.Parent()) // value, ok: ok is false on a miss
		if !ok {
			return false
		}
		cur = parent
	}
	if !reached {
		clear(p.newest) // refold from genesis
	}
	slices.Reverse(pending) // oldest first, the order the chain committed them
	for _, b := range pending {
		for _, cmd := range b.Commands().GetCommands() {
			// DecodeReport rejects everything that is not a valid, correctly
			// signed report, so ordinary client commands are skipped silently.
			// It accepts a report only if its signature verifies against the
			// prober's own key from the configuration, so a replica can only
			// speak for itself (reviewer R1.2), and voids a report that names
			// a target twice (R1.1). validTargets then voids reports with
			// impossible targets (R1.1, see there).
			prober, seq, entries, ok := DecodeReport(p.verifier, cmd.GetData())
			if !ok || !p.validTargets(prober, entries) {
				continue
			}
			// Keep the report with the highest signed Seq per prober, not the
			// one in the latest block (reviewer R1.1). The command envelope is
			// unsigned, so anyone can resubmit an old signed report, and a
			// Byzantine leader can put one in its block; ordering by block
			// would let that replay roll the prober back. A Seq equal to the
			// stored one is ignored too, so the first committed report with a
			// given Seq wins. The result depends only on the committed bytes,
			// so every correct replica keeps the same reports. A Byzantine
			// prober that signs a huge Seq only freezes its own report.
			// Go idiom: a missing map key yields the zero value, so a prober
			// seen for the first time reads as seq 0 (has is false).
			if old, has := p.newest[prober]; has && seq <= old.seq {
				continue
			}
			p.newest[prober] = proberReport{seq: seq, entries: entries}
		}
	}
	p.folded, p.lastFolded = true, c.Hash()
	return true
}

// validTargets reports whether a decoded report may count at all (reviewer
// R1.1, final review I3). The whole report is void, as if never committed,
// if it lists more than n-1 targets, or if any target is the prober itself
// or not a replica of the configuration. Without this, a prober could make
// replicas that do not exist eligible (with a low minReports they then led
// views), and a huge entry list would slow every GetLeader. With distinct
// targets (the codec voids repeats) the first two rules already imply the
// n-1 bound; the length check is a cheap guard that runs before the loop.
// n is read now, at fold time, because the module is built before the
// replicas join the configuration.
func (p *Polling) validTargets(prober hotstuff.ID, entries []RTTEntry) bool {
	if len(entries) > p.config.ReplicaCount()-1 {
		return false
	}
	for _, e := range entries {
		if e.Target == prober {
			return false
		}
		if _, ok := p.config.ReplicaInfo(e.Target); !ok {
			return false
		}
	}
	return true
}

// entries flattens the newest report of every prober into one list, in prober
// order so that the result does not depend on Go's random map iteration.
func (p *Polling) entries() []RTTEntry {
	probers := make([]hotstuff.ID, 0, len(p.newest))
	for id := range p.newest {
		probers = append(probers, id)
	}
	slices.Sort(probers)
	var all []RTTEntry
	for _, id := range probers {
		all = append(all, p.newest[id].entries...)
	}
	return all
}

var _ LeaderRotation = (*Polling)(nil)
