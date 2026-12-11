package leaderrotation

import (
	"fmt"

	"github.com/relab/hotstuff"
	"github.com/relab/hotstuff/core"
	"github.com/relab/hotstuff/core/logging"
	"github.com/relab/hotstuff/protocol"
	"github.com/relab/hotstuff/security/blockchain"
)

// New builds the leader-rotation module called name (round-robin when name is
// empty). chainLength is the consensus chain length, used by the modules that
// look back along the committed chain (carousel, reputation, polling).
// The last two parameters are read only by the polling module:
//   - verifier checks the signatures on the RTT reports that committed blocks
//     carry, against the replicas' configured public keys (reviewer R1.2); the
//     worker passes the replica's crypto.Base.
//   - pollingOpts holds its tunable options (PollingOptions; a zero value
//     selects the defaults).
func New(
	logger logging.Logger,
	config *core.RuntimeConfig,
	blockchain *blockchain.Blockchain,
	viewStates *protocol.ViewStates,
	name string,
	chainLength int,
	verifier Verifier,
	pollingOpts PollingOptions,
) (ld LeaderRotation, _ error) {
	switch name {
	case "":
		fallthrough // default to round-robin if no name is provided
	case NameRoundRobin:
		ld = NewRoundRobin(config)
	case NameFixed:
		ld = NewFixed(hotstuff.ID(1))
	case NameTree:
		ld = NewTreeBased(config)
	case NameCarousel:
		ld = NewCarousel(chainLength, blockchain, viewStates, config, logger)
	case NameReputation:
		ld = NewRepBased(chainLength, viewStates, config, logger)
	case NamePolling:
		// The blockchain and viewStates satisfy the module's narrow interfaces.
		ld = NewPolling(chainLength, blockchain, viewStates, config, verifier, logger, pollingOpts)
	default:
		return nil, fmt.Errorf("invalid leader-rotation algorithm: '%s'", name)
	}
	return
}
