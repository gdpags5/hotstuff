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

	// mu guards the fold state below. GetLeader may be called from several
	// goroutines (Go's lightweight threads), and Go maps are not thread-safe.
	mu sync.Mutex
	// newest holds, per prober, its committed report with the highest Seq.
	newest map[hotstuff.ID]proberReport
	// folded is true once lastFolded is meaningful (a zero Hash is a valid
	// value, so a separate flag is needed).
	folded     bool
	lastFolded hotstuff.Hash // hash of the newest block already folded in
}

// proberReport is one prober's report as kept by fold: its signed sequence
// number and its entries.
type proberReport struct {
	seq     uint64
	entries []RTTEntry
}

// NewPolling creates the module. chainLength is the consensus chain length L
// (3 for chained HotStuff). A MinReports of zero or less selects the default 2f+1, resolved per call.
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
// correct replica computes the same answer (design goal 4).
func (p *Polling) GetLeader(v hotstuff.View) hotstuff.ID {
	n := p.config.ReplicaCount()
	fallback := func(reason string) hotstuff.ID {
		p.logger.Debugf("polling: view=%d fallback=round-robin reason=%s", v, reason)
		return ChooseRoundRobin(v, n)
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

	p.mu.Lock()
	defer p.mu.Unlock() // defer: runs when the function returns (Java finally)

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
	leader, ok := Select(seed, v, entries, minReports, floor)
	if !ok {
		return fallback("below-floor")
	}
	p.logger.Debugf("polling: view=%d candidates=%v leader=%d", v, Candidates(entries, minReports), leader)
	return leader
}

// fold brings the newest-report map up to date with committed block c, and
// reports false (leaving the state untouched) if a needed block is missing
// from the local cache. The caller must hold p.mu.
//
// Incremental: it walks parent links from c back to the last folded block and
// folds only the blocks in between, oldest first. If the walk reaches genesis
// without meeting the last folded block, the old state does not belong to
// this chain, so everything is refolded from scratch.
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
