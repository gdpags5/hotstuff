// Tests for the PoLLiNg leader-rotation module (design: Selection rule steps
// 1-5, Testing: Steady-state check and Determinism). The tests build a real
// chain of blocks that carry signed RTT reports and then ask the module for
// leaders, so the whole path "report in a block -> fold -> select" is covered.

package leaderrotation_test

import (
	"bytes"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/relab/hotstuff"
	"github.com/relab/hotstuff/core"
	"github.com/relab/hotstuff/core/logging"
	"github.com/relab/hotstuff/internal/proto/clientpb"
	"github.com/relab/hotstuff/internal/testutil"
	"github.com/relab/hotstuff/protocol/leaderrotation"
	"github.com/relab/hotstuff/security/crypto"
)

const (
	pollingN = 4 // replicas
	pollingL = 3 // chained HotStuff chain length
)

// fakeQCSig is a quorum signature with a non-empty participant set. The
// module only checks that a QC carries a signature (startup detection), so no
// real cryptography is needed for the chain's quorum certificates.
type fakeQCSig struct{}

// ToBytes returns placeholder bytes; nothing checks them.
func (fakeQCSig) ToBytes() []byte { return []byte("fake") }

// Participants names replica 1 as the only signer: a non-empty set is all the
// QC needs to look like a real (non-start-up) certificate.
func (fakeQCSig) Participants() hotstuff.IDSet {
	set := &crypto.Bitfield{}
	set.Add(1)
	return set
}

// fakeChain is a block store keyed by hash. Go idiom: it satisfies the
// leaderrotation.BlockSource interface implicitly, just by having LocalGet
// (no "implements" keyword as in Java).
type fakeChain map[hotstuff.Hash]*hotstuff.Block

// LocalGet looks the block up by hash; ok is false if the test removed it
// (see TestPollingMissingBlockFallsBack).
func (c fakeChain) LocalGet(h hotstuff.Hash) (*hotstuff.Block, bool) {
	b, ok := c[h]
	return b, ok
}

// fakeCommitted is a settable CommittedSource.
type fakeCommitted struct{ block *hotstuff.Block }

// CommittedBlock returns whatever block the test set as committed.
func (f *fakeCommitted) CommittedBlock() *hotstuff.Block { return f.block }

// pollingEnv is one test world: a chain of views 1..60, a committed-block
// pointer, and the module under test.
type pollingEnv struct {
	chain     fakeChain
	byView    map[hotstuff.View]*hotstuff.Block
	committed *fakeCommitted
	polling   *leaderrotation.Polling
}

// manilaRTTs returns, for prober, the RTTs of the design's Manila scenario:
// every other target at 69.3 / 75.3 / 75.3 / 221.6 ms (targets 1..4).
func manilaRTTs(prober hotstuff.ID) []leaderrotation.TargetRTT {
	rtt := map[hotstuff.ID]time.Duration{
		1: 69300 * time.Microsecond,
		2: 75300 * time.Microsecond,
		3: 75300 * time.Microsecond,
		4: 221600 * time.Microsecond,
	}
	return rttsFrom(prober, rtt)
}

// rttsFrom turns a target -> RTT map into prober's report entries for the
// other three replicas, in target order (a prober does not report itself).
func rttsFrom(prober hotstuff.ID, rtt map[hotstuff.ID]time.Duration) []leaderrotation.TargetRTT {
	var out []leaderrotation.TargetRTT
	for target := hotstuff.ID(1); target <= pollingN; target++ {
		if target != prober {
			out = append(out, leaderrotation.TargetRTT{Target: target, RTT: rtt[target]})
		}
	}
	return out
}

// newPollingConfig builds replica id's configuration with the shared seed 42
// and replicas 1-4. Their keys are fresh and unused: reports are verified by
// the separate verifier given to NewPolling, and the module reads only the
// replica count and IDs from this configuration.
func newPollingConfig(t *testing.T, id hotstuff.ID) *core.RuntimeConfig {
	t.Helper()
	cfg := core.NewRuntimeConfig(id, testutil.GenerateKey(t, crypto.NameECDSA), core.WithSharedRandomSeed(42))
	for i := hotstuff.ID(1); i <= pollingN; i++ {
		cfg.AddReplica(&hotstuff.ReplicaInfo{ID: i, PubKey: testutil.GenerateKey(t, crypto.NameECDSA).Public()})
	}
	return cfg
}

// buildChain makes genesis <- blocks at views 1..60. batches maps a view to
// the commands that block carries (other blocks are empty).
func buildChain(batches map[hotstuff.View][][]byte) (fakeChain, map[hotstuff.View]*hotstuff.Block) {
	chain := fakeChain{}
	genesis := hotstuff.GetGenesis()
	chain[genesis.Hash()] = genesis
	return chain, extendChain(chain, genesis, 1, batches)
}

// extendChain adds blocks at views parent.View()+1 .. 60 on top of parent,
// stores them in chain and returns them by view. proposer goes into every
// block, so two branches built from the same parent with different
// proposers have different hashes (a fork).
func extendChain(chain fakeChain, parent *hotstuff.Block, proposer hotstuff.ID, batches map[hotstuff.View][][]byte) map[hotstuff.View]*hotstuff.Block {
	byView := map[hotstuff.View]*hotstuff.Block{}
	for v := parent.View() + 1; v <= 60; v++ {
		batch := &clientpb.Batch{}
		for i, data := range batches[v] {
			batch.Commands = append(batch.Commands, &clientpb.Command{ClientID: 1, SequenceNumber: uint64(i + 1), Data: data})
		}
		qc := hotstuff.NewQuorumCert(fakeQCSig{}, v-1, parent.Hash())
		b := hotstuff.NewBlock(parent.Hash(), qc, batch, v, proposer)
		chain[b.Hash()] = b
		byView[v] = b
		parent = b
	}
	return byView
}

// newPollingEnv wires a Polling instance (as replica id, default options)
// over the chain.
func newPollingEnv(t *testing.T, id hotstuff.ID, verifier leaderrotation.Verifier, batches map[hotstuff.View][][]byte) *pollingEnv {
	t.Helper()
	return newPollingEnvWith(t, id, verifier, batches, leaderrotation.PollingOptions{})
}

// newPollingEnvWith is newPollingEnv with explicit module options.
func newPollingEnvWith(t *testing.T, id hotstuff.ID, verifier leaderrotation.Verifier, batches map[hotstuff.View][][]byte, opts leaderrotation.PollingOptions) *pollingEnv {
	t.Helper()
	chain, byView := buildChain(batches)
	committed := &fakeCommitted{block: hotstuff.GetGenesis()}
	p := leaderrotation.NewPolling(pollingL, chain, committed, newPollingConfig(t, id), verifier,
		logging.New("polling-test"), opts)
	return &pollingEnv{chain: chain, byView: byView, committed: committed, polling: p}
}

// at positions the committed block as it is when GetLeader(v) runs in steady
// state (v - L - 1) and returns the leader for v.
func (e *pollingEnv) at(v hotstuff.View) hotstuff.ID {
	e.committed.block = e.byView[v-pollingL-1]
	return e.polling.GetLeader(v)
}

// manilaBatches puts all four Manila reports in block 1.
func manilaBatches(t *testing.T, bases map[hotstuff.ID]crypto.Base) map[hotstuff.View][][]byte {
	t.Helper()
	var cmds [][]byte
	for p := hotstuff.ID(1); p <= pollingN; p++ {
		cmds = append(cmds, mustEncode(t, bases[p], p, manilaRTTs(p)))
	}
	return map[hotstuff.View][][]byte{1: cmds}
}

// Step 1: no commit with a QC yet (start-up) -> round-robin. RR(10, 4) = 3.
func TestPollingStartupUsesRoundRobin(t *testing.T) {
	bases := newBases(t, crypto.NameECDSA, pollingN)
	e := newPollingEnv(t, 1, bases[1], manilaBatches(t, bases))
	e.committed.block = hotstuff.GetGenesis()
	if got := e.polling.GetLeader(10); got != 3 {
		t.Fatalf("GetLeader(10) = %d, want 3", got)
	}
}

// Step 1: commit is not at v-L-1 (commits stalled) -> round-robin.
func TestPollingNotSteadyUsesRoundRobin(t *testing.T) {
	bases := newBases(t, crypto.NameECDSA, pollingN)
	e := newPollingEnv(t, 1, bases[1], manilaBatches(t, bases))
	e.committed.block = e.byView[5]
	if got := e.polling.GetLeader(10); got != 3 {
		t.Fatalf("GetLeader(10) = %d, want 3", got)
	}
}

// Step 1: v < L+2 would make v-L-1 underflow an unsigned number; it must be
// handled as round-robin, not crash or misfire.
func TestPollingSmallViewUsesRoundRobin(t *testing.T) {
	bases := newBases(t, crypto.NameECDSA, pollingN)
	e := newPollingEnv(t, 1, bases[1], manilaBatches(t, bases))
	e.committed.block = e.byView[1]
	if got := e.polling.GetLeader(2); got != 3 {
		t.Fatalf("GetLeader(2) = %d, want 3", got)
	}
}

// Steps 2-5 against vectors computed independently in Python:
// int.from_bytes(sha256(f"42:{v}".encode()).digest(), "big") % 3 over [1,2,3].
func TestPollingSteadyStateVectors(t *testing.T) {
	bases := newBases(t, crypto.NameECDSA, pollingN)
	e := newPollingEnv(t, 1, bases[1], manilaBatches(t, bases))
	for v, want := range map[hotstuff.View]hotstuff.ID{10: 2, 11: 3, 12: 2} {
		if got := e.at(v); got != want {
			t.Errorf("GetLeader(%d) = %d, want %d", v, got, want)
		}
	}
}

// The far replica (4, Frankfurt) is never elected in steady state.
func TestPollingNeverPicksFarReplica(t *testing.T) {
	bases := newBases(t, crypto.NameECDSA, pollingN)
	e := newPollingEnv(t, 1, bases[1], manilaBatches(t, bases))
	for v := hotstuff.View(5); v <= 60; v++ {
		if got := e.at(v); got == 4 {
			t.Fatalf("GetLeader(%d) = 4, the far replica", v)
		}
	}
}

// Step 4 (reviewer R1.1 / E2): replica 4 withholds its report, which leaves
// only the far target 4 eligible. Without the floor it would lead every view;
// with it the module falls back to round-robin (RR(10, 4) = 3).
func TestPollingCaptureFallsBackToRoundRobin(t *testing.T) {
	bases := newBases(t, crypto.NameECDSA, pollingN)
	var cmds [][]byte
	for p := hotstuff.ID(1); p <= 3; p++ {
		cmds = append(cmds, mustEncode(t, bases[p], p, manilaRTTs(p)))
	}
	e := newPollingEnv(t, 1, bases[1], map[hotstuff.View][][]byte{1: cmds})
	if got := e.at(10); got != 3 {
		t.Fatalf("GetLeader(10) = %d, want round-robin 3", got)
	}
}

// Step 2: each prober's newest report (highest Seq) wins. Block 3 swaps the
// near and far replicas under Seq 2, so after it commits replica 1 is far and
// must never lead.
func TestPollingNewestReportWins(t *testing.T) {
	bases := newBases(t, crypto.NameECDSA, pollingN)
	batches := manilaBatches(t, bases) // Seq 1
	for p := hotstuff.ID(1); p <= pollingN; p++ {
		batches[3] = append(batches[3], mustEncodeSeq(t, bases[p], p, 2, rttsFrom(p, swappedRTTs)))
	}
	e := newPollingEnv(t, 1, bases[1], batches)
	for v := hotstuff.View(8); v <= 40; v++ {
		if got := e.at(v); got == 1 {
			t.Fatalf("GetLeader(%d) = 1, but its newest reports say it is far", v)
		}
	}
}

// swappedRTTs is the Manila scenario with replicas 1 and 4 swapped: replica 1
// is now the far one.
var swappedRTTs = map[hotstuff.ID]time.Duration{
	1: 221600 * time.Microsecond,
	2: 75300 * time.Microsecond,
	3: 75300 * time.Microsecond,
	4: 69300 * time.Microsecond,
}

// Step 2 (reviewer R1.1, I1): a replayed report cannot roll a prober back.
// Block 1 carries the Manila reports (Seq 1), block 3 the swapped ones
// (Seq 2, replica 1 far), and block 5 replays the old Seq-1 reports, as any
// client or a Byzantine leader could, since the signature is still valid.
// The highest Seq per prober counts, not the latest block, so replica 1 must
// stay excluded after block 5 commits.
func TestPollingReplayedOlderReportIgnored(t *testing.T) {
	bases := newBases(t, crypto.NameECDSA, pollingN)
	batches := map[hotstuff.View][][]byte{}
	for p := hotstuff.ID(1); p <= pollingN; p++ {
		old := mustEncodeSeq(t, bases[p], p, 1, manilaRTTs(p))
		batches[1] = append(batches[1], old)
		batches[3] = append(batches[3], mustEncodeSeq(t, bases[p], p, 2, rttsFrom(p, swappedRTTs)))
		batches[5] = append(batches[5], old) // the replay
	}
	e := newPollingEnv(t, 1, bases[1], batches)
	for v := hotstuff.View(10); v <= 60; v++ { // C = v-L-1 >= 6, past the replay
		if got := e.at(v); got == 1 {
			t.Fatalf("GetLeader(%d) = 1: the replayed Seq-1 reports overrode the newer Seq-2 ones", v)
		}
	}
}

// Step 2: within one block, too, the higher Seq wins whatever the command
// order, and a report with the same Seq as the stored one is ignored.
func TestPollingHigherSeqWinsWithinBlock(t *testing.T) {
	bases := newBases(t, crypto.NameECDSA, pollingN)
	batches := map[hotstuff.View][][]byte{}
	for p := hotstuff.ID(1); p <= pollingN; p++ {
		batches[1] = append(batches[1],
			mustEncodeSeq(t, bases[p], p, 7, rttsFrom(p, swappedRTTs)),
			mustEncodeSeq(t, bases[p], p, 3, manilaRTTs(p)), // older, later in the block
			mustEncodeSeq(t, bases[p], p, 7, manilaRTTs(p)), // same Seq, different content
		)
	}
	e := newPollingEnv(t, 1, bases[1], batches)
	for v := hotstuff.View(5); v <= 60; v++ {
		if got := e.at(v); got == 1 {
			t.Fatalf("GetLeader(%d) = 1: a lower or equal Seq replaced the Seq-7 report", v)
		}
	}
}

// Step 2 (reviewer R1.1, I3): a report that names a target outside the
// configuration, names its own prober, or lists more than n-1 targets is
// void as a whole, so the prober's previous valid report keeps counting.
// Block 1 holds the four Manila reports (Seq 1); block 3 holds prober 4's
// invalid Seq-2 report. Had it been accepted, prober 4's opinion of 1, 2
// and 3 would be gone, leaving them 2 reports each (below the default
// minReports 3), and the module would fall back to round-robin. Voided, the
// leaders must equal those of the Manila chain without block 3.
func TestPollingVoidsInvalidReports(t *testing.T) {
	bases := newBases(t, crypto.NameECDSA, pollingN)
	baseline := newPollingEnv(t, 1, bases[1], manilaBatches(t, bases))
	want := map[hotstuff.View]hotstuff.ID{}
	for v := hotstuff.View(10); v <= 60; v++ {
		want[v] = baseline.at(v)
	}
	ms := time.Millisecond
	for name, rtts := range map[string][]leaderrotation.TargetRTT{
		"target not a replica": {{Target: 9, RTT: ms}},
		"target is the prober": {{Target: 4, RTT: ms}},
		"more than n-1 targets": {
			{Target: 9, RTT: ms}, {Target: 10, RTT: ms}, {Target: 11, RTT: ms}, {Target: 12, RTT: ms},
		},
	} {
		t.Run(name, func(t *testing.T) {
			batches := manilaBatches(t, bases)
			batches[3] = [][]byte{mustEncodeSeq(t, bases[4], 4, 2, rtts)}
			e := newPollingEnv(t, 1, bases[1], batches)
			for v := hotstuff.View(10); v <= 60; v++ {
				if got := e.at(v); got != want[v] {
					t.Fatalf("GetLeader(%d) = %d, want %d: the invalid report was not voided", v, got, want[v])
				}
			}
		})
	}
}

// I3, the review's scratch case: with minReports 1, one prober listing the
// non-existent replicas 98 and 99 as fast must not make them leaders.
func TestPollingNonReplicaTargetsCannotLead(t *testing.T) {
	bases := newBases(t, crypto.NameECDSA, pollingN)
	batches := manilaBatches(t, bases)
	fake := append(manilaRTTs(4),
		leaderrotation.TargetRTT{Target: 98, RTT: time.Millisecond},
		leaderrotation.TargetRTT{Target: 99, RTT: time.Millisecond})
	batches[3] = [][]byte{mustEncodeSeq(t, bases[4], 4, 2, fake)}
	e := newPollingEnvWith(t, 1, bases[1], batches, leaderrotation.PollingOptions{MinReports: 1})
	for v := hotstuff.View(10); v <= 60; v++ {
		if got := e.at(v); got > pollingN {
			t.Fatalf("GetLeader(%d) = %d, a replica that does not exist", v, got)
		}
	}
}

// Step 2, incremental fold: jumping from C at view 1 to C at view 8 in one
// call (as when GetLeader is not called for some views) must give the same
// state as folding block by block. Block 6 carries the swapped reports
// (Seq 2) and block 7 a conflicting report with the same Seq 2; only the
// first committed one may count, so a jump that folded block 7 before
// block 6 would differ.
func TestPollingFoldJumpEqualsStepwise(t *testing.T) {
	bases := newBases(t, crypto.NameECDSA, pollingN)
	batches := manilaBatches(t, bases)
	for p := hotstuff.ID(1); p <= pollingN; p++ {
		batches[6] = append(batches[6], mustEncodeSeq(t, bases[p], p, 2, rttsFrom(p, swappedRTTs)))
		batches[7] = append(batches[7], mustEncodeSeq(t, bases[p], p, 2, manilaRTTs(p)))
	}
	jump := newPollingEnv(t, 1, bases[1], batches)
	step := newPollingEnv(t, 1, bases[1], batches)
	jump.at(5) // C = block 1
	for v := hotstuff.View(5); v < 12; v++ {
		step.at(v)
	}
	for v := hotstuff.View(12); v <= 60; v++ { // the first call jumps C from block 1 to block 8
		a, b := jump.at(v), step.at(v)
		if a != b {
			t.Fatalf("GetLeader(%d): jump %d, block by block %d", v, a, b)
		}
		if a == 1 {
			t.Fatalf("GetLeader(%d) = 1: the Seq-2 swap in block 6 was lost", v)
		}
	}
}

// Step 2, refold: if C moves to a block whose ancestry does not contain the
// last folded block, the walk reaches genesis and the state is rebuilt from
// that branch alone, deterministically (no map-order chance involved).
// Committed blocks never fork in HotStuff, but the module must not keep
// reports from a branch it no longer follows. The main branch carries the
// swapped reports with Seq 2; the fork (from block 2, other proposer) only
// the Manila reports with Seq 1. Without the rebuild the stale Seq-2 reports
// would win, so the module must agree with a fresh instance that only ever
// saw the fork.
func TestPollingRefoldOnOtherBranch(t *testing.T) {
	bases := newBases(t, crypto.NameECDSA, pollingN)
	mainBatches := map[hotstuff.View][][]byte{}
	forkBatches := map[hotstuff.View][][]byte{}
	for p := hotstuff.ID(1); p <= pollingN; p++ {
		mainBatches[3] = append(mainBatches[3], mustEncodeSeq(t, bases[p], p, 2, rttsFrom(p, swappedRTTs)))
		forkBatches[4] = append(forkBatches[4], mustEncodeSeq(t, bases[p], p, 1, manilaRTTs(p)))
	}
	moved := newPollingEnv(t, 1, bases[1], mainBatches)
	for v := hotstuff.View(8); v <= 12; v++ {
		moved.at(v) // fold the main branch up to block 8
	}
	moved.byView = extendChain(moved.chain, moved.byView[2], 2, forkBatches)

	fresh := newPollingEnv(t, 1, bases[1], nil)
	fresh.byView = extendChain(fresh.chain, fresh.byView[2], 2, forkBatches)

	led1 := false
	for v := hotstuff.View(9); v <= 60; v++ { // C = fork block 5 .. 56
		a, b := moved.at(v), fresh.at(v)
		if a != b {
			t.Fatalf("GetLeader(%d): after moving branch %d, fresh instance %d", v, a, b)
		}
		led1 = led1 || a == 1
	}
	if !led1 {
		t.Fatal("replica 1 never led on the fork, so the test cannot tell the branches apart")
	}
}

// Step 2 (reviewer R1.2): a report naming prober 4 but signed by replica 1 is
// ignored, so the result equals the capture case (round-robin 3).
func TestPollingIgnoresForgedReport(t *testing.T) {
	bases := newBases(t, crypto.NameECDSA, pollingN)
	var cmds [][]byte
	for p := hotstuff.ID(1); p <= 3; p++ {
		cmds = append(cmds, mustEncode(t, bases[p], p, manilaRTTs(p)))
	}
	cmds = append(cmds, mustEncode(t, bases[1], 4, manilaRTTs(4)))
	e := newPollingEnv(t, 1, bases[1], map[hotstuff.View][][]byte{1: cmds})
	if got := e.at(10); got != 3 {
		t.Fatalf("GetLeader(10) = %d, want round-robin 3", got)
	}
}

// Goal 4: replicas 1 and 3 (separate instances, same seed, same chain) agree
// on every view.
func TestPollingReplicasAgree(t *testing.T) {
	bases := newBases(t, crypto.NameECDSA, pollingN)
	batches := manilaBatches(t, bases)
	chain, byView := buildChain(batches)
	mk := func(id hotstuff.ID) (*leaderrotation.Polling, *fakeCommitted) {
		c := &fakeCommitted{block: hotstuff.GetGenesis()}
		return leaderrotation.NewPolling(pollingL, chain, c, newPollingConfig(t, id), bases[id],
			logging.New("polling-test"), leaderrotation.PollingOptions{}), c
	}
	p1, c1 := mk(1)
	p3, c3 := mk(3)
	for v := hotstuff.View(5); v <= 60; v++ {
		c1.block, c3.block = byView[v-pollingL-1], byView[v-pollingL-1]
		if a, b := p1.GetLeader(v), p3.GetLeader(v); a != b {
			t.Fatalf("view %d: replica 1 picks %d, replica 3 picks %d", v, a, b)
		}
	}
}

// A block the cache cannot supply must not corrupt state: round-robin now,
// and the next call (once the block is back) still works.
func TestPollingMissingBlockFallsBack(t *testing.T) {
	bases := newBases(t, crypto.NameECDSA, pollingN)
	e := newPollingEnv(t, 1, bases[1], manilaBatches(t, bases))
	delete(e.chain, e.byView[2].Hash())
	if got := e.at(10); got != 3 { // RR(10, 4) = 3; polling would give 2
		t.Fatalf("GetLeader(10) = %d, want round-robin 3", got)
	}
	e.chain[e.byView[2].Hash()] = e.byView[2]
	if got := e.at(10); got != 2 {
		t.Fatalf("after restoring the block GetLeader(10) = %d, want 2", got)
	}
}

// Production order (reviewer R1.1): the module is built BEFORE the replicas
// join the configuration, so ReplicaCount() is 0 at construction. The default
// minReports must still be 2f+1 at selection time, so the capture case falls
// back to round-robin instead of electing the lone eligible replica 4.
func TestPollingDefaultMinReportsResolvedAfterConstruction(t *testing.T) {
	bases := newBases(t, crypto.NameECDSA, pollingN)
	var cmds [][]byte
	for p := hotstuff.ID(1); p <= 3; p++ {
		cmds = append(cmds, mustEncode(t, bases[p], p, manilaRTTs(p)))
	}
	chain, byView := buildChain(map[hotstuff.View][][]byte{1: cmds})
	cfg := core.NewRuntimeConfig(1, testutil.GenerateKey(t, crypto.NameECDSA), core.WithSharedRandomSeed(42))
	committed := &fakeCommitted{}
	p := leaderrotation.NewPolling(pollingL, chain, committed, cfg, bases[1],
		logging.New("polling-test"), leaderrotation.PollingOptions{})
	for i := hotstuff.ID(1); i <= pollingN; i++ { // replicas join after construction
		cfg.AddReplica(&hotstuff.ReplicaInfo{ID: i, PubKey: testutil.GenerateKey(t, crypto.NameECDSA).Public()})
	}
	committed.block = byView[6]
	if got := p.GetLeader(10); got != 3 {
		t.Fatalf("GetLeader(10) = %d, want round-robin 3", got)
	}
}

// logCapture builds a Debug-level logger writing to a buffer, so tests can
// assert on the exact log lines (Task 7 greps for them).
func logCapture(t *testing.T) (logging.Logger, *bytes.Buffer) {
	t.Helper()
	logging.SetLogLevel("debug")
	buf := &bytes.Buffer{}
	return logging.NewWithDest(buf, "polling-test"), buf
}

// capturedEnv is like newPollingEnv but with a capturing logger.
func capturedEnv(t *testing.T, batches map[hotstuff.View][][]byte, verifier leaderrotation.Verifier) (*pollingEnv, *bytes.Buffer) {
	t.Helper()
	logger, buf := logCapture(t)
	chain, byView := buildChain(batches)
	committed := &fakeCommitted{block: hotstuff.GetGenesis()}
	p := leaderrotation.NewPolling(pollingL, chain, committed, newPollingConfig(t, 1), verifier,
		logger, leaderrotation.PollingOptions{})
	return &pollingEnv{chain: chain, byView: byView, committed: committed, polling: p}, buf
}

// wantLog fails the test unless the captured log contains want.
func wantLog(t *testing.T, buf *bytes.Buffer, want string) {
	t.Helper()
	if !strings.Contains(buf.String(), want) {
		t.Fatalf("log missing %q; got:\n%s", want, buf.String())
	}
}

// Step 1 reached for real: a block whose QC carries no signature (as the
// first block in production does) is a start-up commit. Also asserts the
// fallback reason, which genesis-as-C cannot show (genesis is "not-steady").
func TestPollingStartupReasonLogged(t *testing.T) {
	bases := newBases(t, crypto.NameECDSA, pollingN)
	e, buf := capturedEnv(t, manilaBatches(t, bases), bases[1])
	genesis := hotstuff.GetGenesis()
	unsigned := hotstuff.NewBlock(genesis.Hash(), hotstuff.NewQuorumCert(nil, 0, genesis.Hash()), &clientpb.Batch{}, 1, 1)
	e.committed.block = unsigned
	if got := e.polling.GetLeader(5); got != 2 { // RR(5, 4) = 2
		t.Fatalf("GetLeader(5) = %d, want 2", got)
	}
	wantLog(t, buf, "polling: view=5 fallback=round-robin reason=startup")
}

// Underflow guard: with C at view 1 and v = 2, v-L-1 would wrap around.
func TestPollingSmallViewReasonLogged(t *testing.T) {
	bases := newBases(t, crypto.NameECDSA, pollingN)
	e, buf := capturedEnv(t, manilaBatches(t, bases), bases[1])
	e.committed.block = e.byView[1]
	e.polling.GetLeader(2)
	wantLog(t, buf, "polling: view=2 fallback=round-robin reason=small-view")
}

// Step 1: C at view 5 is not v-L-1 = 6 for v = 10, so the reason logged is
// not-steady.
func TestPollingNotSteadyReasonLogged(t *testing.T) {
	bases := newBases(t, crypto.NameECDSA, pollingN)
	e, buf := capturedEnv(t, manilaBatches(t, bases), bases[1])
	e.committed.block = e.byView[5]
	e.polling.GetLeader(10)
	wantLog(t, buf, "polling: view=10 fallback=round-robin reason=not-steady")
}

// Step 4: with prober 4's report missing only replica 4 is eligible, one
// candidate below the floor 3, so the reason logged is below-floor.
func TestPollingBelowFloorReasonLogged(t *testing.T) {
	bases := newBases(t, crypto.NameECDSA, pollingN)
	var cmds [][]byte
	for p := hotstuff.ID(1); p <= 3; p++ {
		cmds = append(cmds, mustEncode(t, bases[p], p, manilaRTTs(p)))
	}
	e, buf := capturedEnv(t, map[hotstuff.View][][]byte{1: cmds}, bases[1])
	e.at(10)
	wantLog(t, buf, "polling: view=10 fallback=round-robin reason=below-floor")
}

// Steps 2-5: the PoLLiNg path logs the candidate set and the pick; the
// orchestration test and the README grep for this exact format.
func TestPollingSteadyPathLogged(t *testing.T) {
	bases := newBases(t, crypto.NameECDSA, pollingN)
	e, buf := capturedEnv(t, manilaBatches(t, bases), bases[1])
	e.at(10)
	wantLog(t, buf, "polling: view=10 candidates=[1 2 3] leader=2")
}

// I4: Stats counts every view once, at its first GetLeader call, by how its
// leader was chosen, and tracks the PoLLiNg share after the warm-up.
// Repeated calls for a view (the voter, the synchronizer and the vote
// aggregator all ask) and late calls for an older view are not counted again.
func TestPollingStatsCountEachViewOnce(t *testing.T) {
	bases := newBases(t, crypto.NameECDSA, pollingN)
	e := newPollingEnv(t, 1, bases[1], manilaBatches(t, bases))

	e.committed.block = hotstuff.GetGenesis()
	e.polling.GetLeader(3) // startup
	e.polling.GetLeader(3) // same view again: not counted
	e.at(10)               // PoLLiNg, the first PoLLiNg view
	e.at(10)
	e.at(11)                        // PoLLiNg
	e.committed.block = e.byView[5] // commits stalled
	e.polling.GetLeader(12)         // not-steady
	e.at(13)                        // PoLLiNg
	e.at(11)                        // older view, already counted

	got := e.polling.Stats()
	want := leaderrotation.PollingStats{
		Views:             5, // 3, 10, 11, 12, 13
		Polling:           3, // 10, 11, 13
		Fallback:          map[string]int{"startup": 1, "not-steady": 1},
		FirstPollingView:  10,
		SinceFirstPolling: 4, // 10, 11, 12, 13
	}
	if got.Views != want.Views || got.Polling != want.Polling ||
		got.FirstPollingView != want.FirstPollingView || got.SinceFirstPolling != want.SinceFirstPolling ||
		!maps.Equal(got.Fallback, want.Fallback) {
		t.Fatalf("Stats() = %+v, want %+v", got, want)
	}
	got.Fallback["startup"] = 99 // Stats returns a copy
	if e.polling.Stats().Fallback["startup"] != 1 {
		t.Fatal("Stats() exposes the module's own map")
	}
}
