// Tests for the PoLLiNg leader-rotation module (design: Selection rule steps
// 1-5, Testing: Steady-state check and Determinism). The tests build a real
// chain of blocks that carry signed RTT reports and then ask the module for
// leaders, so the whole path "report in a block -> fold -> select" is covered.

package leaderrotation_test

import (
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

func (fakeQCSig) ToBytes() []byte { return []byte("fake") }
func (fakeQCSig) Participants() hotstuff.IDSet {
	set := &crypto.Bitfield{}
	set.Add(1)
	return set
}

// fakeChain is a block store keyed by hash. Go idiom: it satisfies the
// leaderrotation.BlockSource interface implicitly, just by having LocalGet
// (no "implements" keyword as in Java).
type fakeChain map[hotstuff.Hash]*hotstuff.Block

func (c fakeChain) LocalGet(h hotstuff.Hash) (*hotstuff.Block, bool) {
	b, ok := c[h]
	return b, ok
}

// fakeCommitted is a settable CommittedSource.
type fakeCommitted struct{ block *hotstuff.Block }

func (f *fakeCommitted) CommittedBlock() *hotstuff.Block { return f.block }

// pollingEnv is one test world: a chain of views 1..60, a committed-block
// pointer, and the module under test.
type pollingEnv struct {
	chain     fakeChain
	byView    map[hotstuff.View]*hotstuff.Block
	committed *fakeCommitted
	polling   *leaderrotation.Polling
}

// manilaReports returns, for prober, the reports of the design's Manila
// scenario: every other target at 69.3 / 75.3 / 75.3 / 221.6 ms (targets 1..4).
func manilaRTTs(prober hotstuff.ID) []leaderrotation.TargetRTT {
	rtt := map[hotstuff.ID]time.Duration{
		1: 69300 * time.Microsecond,
		2: 75300 * time.Microsecond,
		3: 75300 * time.Microsecond,
		4: 221600 * time.Microsecond,
	}
	return rttsFrom(prober, rtt)
}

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
// and all four replicas' keys.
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
	byView := map[hotstuff.View]*hotstuff.Block{}
	genesis := hotstuff.GetGenesis()
	chain[genesis.Hash()] = genesis
	parent := genesis
	for v := hotstuff.View(1); v <= 60; v++ {
		batch := &clientpb.Batch{}
		for i, data := range batches[v] {
			batch.Commands = append(batch.Commands, &clientpb.Command{ClientID: 1, SequenceNumber: uint64(i + 1), Data: data})
		}
		qc := hotstuff.NewQuorumCert(fakeQCSig{}, v-1, parent.Hash())
		b := hotstuff.NewBlock(parent.Hash(), qc, batch, v, 1)
		chain[b.Hash()] = b
		byView[v] = b
		parent = b
	}
	return chain, byView
}

// newPollingEnv wires a Polling instance (as replica id) over the chain.
func newPollingEnv(t *testing.T, id hotstuff.ID, verifier leaderrotation.Verifier, batches map[hotstuff.View][][]byte) *pollingEnv {
	t.Helper()
	chain, byView := buildChain(batches)
	committed := &fakeCommitted{block: hotstuff.GetGenesis()}
	p := leaderrotation.NewPolling(pollingL, chain, committed, newPollingConfig(t, id), verifier,
		logging.New("polling-test"), leaderrotation.PollingOptions{})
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

// Step 2: the newest report per prober wins. Block 3 swaps the near and far
// replicas, so after it commits replica 1 is far and must never lead.
func TestPollingNewestReportWins(t *testing.T) {
	bases := newBases(t, crypto.NameECDSA, pollingN)
	batches := manilaBatches(t, bases)
	swapped := map[hotstuff.ID]time.Duration{
		1: 221600 * time.Microsecond,
		2: 75300 * time.Microsecond,
		3: 75300 * time.Microsecond,
		4: 69300 * time.Microsecond,
	}
	for p := hotstuff.ID(1); p <= pollingN; p++ {
		batches[3] = append(batches[3], mustEncode(t, bases[p], p, rttsFrom(p, swapped)))
	}
	e := newPollingEnv(t, 1, bases[1], batches)
	for v := hotstuff.View(8); v <= 40; v++ {
		if got := e.at(v); got == 1 {
			t.Fatalf("GetLeader(%d) = 1, but its newest reports say it is far", v)
		}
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
