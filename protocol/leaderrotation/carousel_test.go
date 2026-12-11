// Test for the Carousel steady-state check (design: Constraints, "Upstream
// Carousel is effectively round-robin"). Carousel is the baseline the paper
// compares PoLLiNg against, so it must really leave round-robin once the
// chain is committing.

package leaderrotation_test

import (
	"testing"

	"github.com/relab/hotstuff"
	"github.com/relab/hotstuff/internal/testutil"
	"github.com/relab/hotstuff/protocol"
	"github.com/relab/hotstuff/protocol/leaderrotation"
	"github.com/relab/hotstuff/security/crypto"
)

// carouselQCSig is a quorum signature whose participants are replicas 1, 2
// and 3 (a 2f+1 quorum for n=4). Carousel picks its leader among these.
type carouselQCSig struct{}

// ToBytes returns placeholder bytes; Carousel never checks them.
func (carouselQCSig) ToBytes() []byte { return []byte("fake") }

// Participants returns the signers {1, 2, 3}, the set Carousel picks from.
func (carouselQCSig) Participants() hotstuff.IDSet {
	set := &crypto.Bitfield{}
	set.Add(1)
	set.Add(2)
	set.Add(3)
	return set
}

// TestCarouselLeavesRoundRobinInSteadyState commits a block C at view 7 and
// asks for the leader of view 11 = 7 + L + 1 with L = 3. Every GetLeader(v)
// call runs before view v's own commit, so this is the steady-state shape.
// Round-robin would give replica 4; Carousel must instead pick among the QC
// signers {1,2,3} minus C's proposer (1), i.e. replica 2 or 3.
func TestCarouselLeavesRoundRobinInSteadyState(t *testing.T) {
	const chainLength = 3
	e := testutil.WireUpEssentials(t, 1, crypto.NameECDSA)
	viewStates, err := protocol.NewViewStates(e.Blockchain(), e.Authority())
	if err != nil {
		t.Fatal(err)
	}

	// A parent block and the committed block C (view 7, proposer 1) whose QC
	// is signed by {1,2,3}. C's own QC certifies the parent.
	genesis := hotstuff.GetGenesis()
	parent := hotstuff.NewBlock(genesis.Hash(), hotstuff.NewQuorumCert(carouselQCSig{}, 5, genesis.Hash()), nil, 6, 2)
	e.Blockchain().Store(parent)
	c := hotstuff.NewBlock(parent.Hash(), hotstuff.NewQuorumCert(carouselQCSig{}, 6, parent.Hash()), nil, 7, 1)
	e.Blockchain().Store(c)
	viewStates.UpdateCommittedBlock(c)

	carousel := leaderrotation.NewCarousel(chainLength, e.Blockchain(), viewStates, newPollingConfig(t, 1), e.Logger())

	got := carousel.GetLeader(11)
	if got != 2 && got != 3 {
		t.Fatalf("GetLeader(11) = %d, want 2 or 3 (round-robin would give 4)", got)
	}
}
