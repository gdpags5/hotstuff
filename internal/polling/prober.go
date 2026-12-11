// Package polling measures round-trip times (RTTs) between replicas for PoLLiNg
// leader selection. It does not decide anything about consensus: agreement on
// blocks stays with chained HotStuff and PoLLiNg only supplies the latency data
// used to pick the leader (E1 / R2.1).
//
// Design: Measurement. samples.go stores RTTs, service.go answers pings and
// prober.go sends them periodically.
package polling

import (
	"context"
	"sync"
	"time"

	"github.com/relab/hotstuff"
	"github.com/relab/hotstuff/core/logging"
	"github.com/relab/hotstuff/internal/latency"
	"github.com/relab/hotstuff/internal/proto/pollingpb"
)

// DefaultProbeInterval and DefaultReportInterval are P and R when the
// configuration leaves them zero (design: Measurement: P = 1 s, R = 5 s).
// time.Duration is an int64 count of nanoseconds; these are typed constants.
const (
	DefaultProbeInterval  = time.Second
	DefaultReportInterval = 5 * time.Second
)

// Intervals returns the probe interval P and report interval R to use, with
// the defaults applied to values that are zero (unset) or negative. Both the
// worker (which runs the prober and reporter) and the config loader (which
// checks P < 2R) call it, so they always agree on the effective values. Go
// idiom: a function can return several values.
func Intervals(probe, report time.Duration) (time.Duration, time.Duration) {
	if probe <= 0 {
		probe = DefaultProbeInterval
	}
	if report <= 0 {
		report = DefaultReportInterval
	}
	return probe, report
}

// Prober pings every other replica and records the measured RTTs.
type Prober struct {
	self     hotstuff.ID
	nodes    *pollingpb.Configuration
	lm       latency.Matrix
	samples  *Samples
	interval time.Duration
	logger   logging.Logger
}

// NewProber builds a prober for replica self. interval is both the period
// between probe rounds and the timeout of a single ping.
func NewProber(self hotstuff.ID, nodes *pollingpb.Configuration, lm latency.Matrix, samples *Samples, interval time.Duration, logger logging.Logger) *Prober {
	return &Prober{self: self, nodes: nodes, lm: lm, samples: samples, interval: interval, logger: logger}
}

// ProbeOnce pings every peer once, all at the same time, and waits for all of
// them to finish. Each ping runs in its own goroutine (a lightweight thread);
// the sync.WaitGroup is a counter, like a Java CountDownLatch, that lets us
// wait for all goroutines. A failed or timed-out ping records nothing: a 0
// sample would look like an impossibly fast peer.
func (p *Prober) ProbeOnce(ctx context.Context) {
	var wg sync.WaitGroup
	for _, node := range p.nodes.Nodes() {
		peer := hotstuff.ID(node.ID())
		if peer == p.self {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			// context.Context carries cancellation and deadlines across calls;
			// WithTimeout derives one that expires after interval, and cancel
			// releases its resources.
			pingCtx, cancel := context.WithTimeout(ctx, p.interval)
			defer cancel()
			start := time.Now()
			if _, err := node.Ping(pingCtx, &pollingpb.PingRequest{}); err != nil {
				p.logger.Debugf("ping to replica %d failed: %v", peer, err)
				return
			}
			// Return leg of the emulated latency: the peer already slept for
			// Delay(peer, self) on the request; this is the mirrored pair, so
			// the RTT includes both one-way delays.
			p.lm.Delay(p.self, peer)
			p.samples.Record(peer, time.Since(start), time.Now())
		}()
	}
	wg.Wait()
}

// Run probes every interval until ctx is cancelled. It blocks, so callers start
// it in its own goroutine. Cancelling ctx stops the loop and aborts in-flight pings.
func (p *Prober) Run(ctx context.Context) {
	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()
	for {
		p.ProbeOnce(ctx)
		select { // like a switch over channel events: whichever happens first wins
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
