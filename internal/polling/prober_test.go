// prober_test.go runs real gorums servers on loopback to check that the prober
// measures both emulated one-way delays and skips unreachable peers.
// Design: Measurement.

package polling

import (
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/relab/gorums"
	"github.com/relab/hotstuff"
	"github.com/relab/hotstuff/core"
	"github.com/relab/hotstuff/core/logging"
	"github.com/relab/hotstuff/internal/latency"
	"github.com/relab/hotstuff/internal/proto/pollingpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

// hotstuffID converts a plain int to a replica ID, keeping test tables short.
func hotstuffID(n int) hotstuff.ID { return hotstuff.ID(n) }

// startReplica serves the ping service for replica id and returns its address.
// It opens the listener itself rather than via internal/testutil: testutil
// imports the server package, which imports this package, and Go forbids
// that import cycle in a package's own tests.
func startReplica(t *testing.T, id hotstuff.ID, lm latency.Matrix) string {
	t.Helper()
	lis, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := gorums.NewServer()
	RegisterService(srv, id, core.NewRuntimeConfig(id, nil), lm)
	go func() { _ = srv.Serve(lis) }() // Serve blocks, so run it in a goroutine
	t.Cleanup(srv.Stop)
	return lis.Addr().String()
}

// newProber connects replica 1 to the given id->address map, using the same
// "id" metadata and insecure dial option as network.GorumsSender.Connect.
func newProber(t *testing.T, lm latency.Matrix, addrs map[uint32]string, samples *Samples, interval time.Duration) *Prober {
	t.Helper()
	md := metadata.New(nil)
	md.Set("id", "1")
	mgr := pollingpb.NewManager(
		gorums.WithMetadata(md),
		gorums.WithGrpcDialOptions(grpc.WithTransportCredentials(insecure.NewCredentials())),
	)
	t.Cleanup(mgr.Close)
	nodeMap := make(map[string]uint32)
	for id, a := range addrs {
		nodeMap[a] = id
	}
	cfg, err := mgr.NewConfiguration(gorums.WithNodeMap(nodeMap))
	if err != nil {
		t.Fatal(err)
	}
	return NewProber(1, cfg, lm, samples, interval, logging.New("test"))
}

// The measured RTT must cover the request delay (slept by the server) and the
// return delay (slept by the prober).
func TestProbeRecordsBothOneWayDelays(t *testing.T) {
	lm := latency.MatrixFrom([]string{"Manila", "Frankfurt", "Tokyo"})
	addrs := map[uint32]string{2: startReplica(t, 2, lm), 3: startReplica(t, 3, lm)}
	samples := NewSamples(time.Minute)
	p := newProber(t, lm, addrs, samples, 5*time.Second)

	p.ProbeOnce(t.Context())

	want := lm.Latency(1, 2) + lm.Latency(2, 1)
	var got time.Duration
	found := false
	for _, e := range samples.Snapshot(time.Now()) {
		if e.Target == 2 {
			got, found = e.RTT, true
		}
	}
	if !found {
		t.Fatal("no sample for peer 2")
	}
	if got < want || got >= want+50*time.Millisecond {
		t.Fatalf("RTT %v not in [%v, %v)", got, want, want+50*time.Millisecond)
	}
}

// A peer nobody listens on yields an error, which must record nothing.
func TestProbeSkipsUnreachablePeer(t *testing.T) {
	lm := latency.MatrixFrom([]string{"Manila", "Frankfurt", "Tokyo", "Sydney"})
	dead, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatal(err)
	}
	deadAddr := dead.Addr().String()
	dead.Close() // closed listener: connections are refused
	addrs := map[uint32]string{2: startReplica(t, 2, lm), 4: deadAddr}
	samples := NewSamples(time.Minute)
	p := newProber(t, lm, addrs, samples, time.Second)

	p.ProbeOnce(t.Context())

	for _, e := range samples.Snapshot(time.Now()) {
		if e.Target == 4 {
			t.Fatal(fmt.Sprintf("unexpected sample for unreachable peer: %v", e))
		}
	}
}

// The ping handler must release the replica stream before it sleeps the
// emulated delay. gorums handles one stream's requests one at a time, so a
// ping that sleeps while holding the stream would hold back the consensus
// messages queued behind it, slowing consensus in every emulated run. Two
// pings sent together on one stream must therefore overlap.
func TestPingDoesNotBlockStream(t *testing.T) {
	lm := latency.MatrixFrom([]string{"Manila", "Frankfurt"})
	addrs := map[uint32]string{2: startReplica(t, 2, lm)}
	p := newProber(t, lm, addrs, NewSamples(time.Minute), 5*time.Second)
	node := p.nodes.Nodes()[0]
	// Warm-up: the first call also sets up the connection.
	if _, err := node.Ping(t.Context(), &pollingpb.PingRequest{}); err != nil {
		t.Fatal(err)
	}
	delay := lm.Latency(2, 1) // what the server sleeps per ping

	start := time.Now()
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() { // runs the function in a new goroutine and counts it
			if _, err := node.Ping(t.Context(), &pollingpb.PingRequest{}); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()

	if elapsed := time.Since(start); elapsed >= delay*3/2 {
		t.Fatalf("two concurrent pings took %v, want < %v: a ping holds the stream for its %v delay", elapsed, delay*3/2, delay)
	}
}
