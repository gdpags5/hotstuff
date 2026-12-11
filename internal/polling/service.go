// service.go is the server side of the ping used to measure RTTs between replicas.
//
// Design: Measurement. A replica answers each Ping immediately, after emulating
// the request-leg network delay when a latency matrix is configured, so the
// prober's clock covers the full emulated round trip.

package polling

import (
	"github.com/relab/gorums"
	"github.com/relab/hotstuff"
	"github.com/relab/hotstuff/core"
	"github.com/relab/hotstuff/internal/latency"
	"github.com/relab/hotstuff/internal/proto/pollingpb"
)

// pingService implements pollingpb.PollingServer. Go interfaces are satisfied
// implicitly: having a method with the right signature is enough, there is no
// "implements" keyword.
type pingService struct {
	self   hotstuff.ID
	config *core.RuntimeConfig
	lm     latency.Matrix
}

// Ping answers a probe. It identifies the caller the same way the consensus
// handlers do (core.RuntimeConfig.PeerIDFromContext), then sleeps for the
// emulated one-way latency using the same argument order as
// server.addNetworkDelay (receiver first, sender second): Delay(self, peer).
// The prober adds the mirrored return leg. Latency emulation is a no-op when
// the matrix is disabled. If the caller cannot be identified the error is
// returned and the prober records nothing for this ping.
func (p *pingService) Ping(ctx gorums.ServerCtx, _ *pollingpb.PingRequest) (*pollingpb.PingReply, error) {
	// Go functions can return several values; err is the Go replacement for exceptions.
	peer, err := p.config.PeerIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	// gorums runs the requests of one replica stream one at a time; Release
	// lets the next one start now. Without it, consensus messages queued
	// behind this ping would wait out its emulated delay too, so probing
	// would slow consensus in emulation. The ping's own RTT is unchanged.
	ctx.Release()
	p.lm.Delay(p.self, peer)
	return &pollingpb.PingReply{}, nil
}

// RegisterService makes srv answer Ping RPCs for replica self. Task 5 calls it
// when polling is enabled on a replica.
func RegisterService(srv *gorums.Server, self hotstuff.ID, config *core.RuntimeConfig, lm latency.Matrix) {
	pollingpb.RegisterPollingServer(srv, &pingService{self: self, config: config, lm: lm})
}
