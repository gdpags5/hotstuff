// prober_test.go runs real gorums servers on loopback to check that the prober
// measures both emulated one-way delays and skips unreachable peers.
// Design: Measurement.

package polling

import (
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/relab/gorums"
	"github.com/relab/hotstuff"
	"github.com/relab/hotstuff/core"
	"github.com/relab/hotstuff/core/logging"
	"github.com/relab/hotstuff/internal/latency"
	"github.com/relab/hotstuff/internal/proto/pollingpb"
	"github.com/relab/hotstuff/internal/testutil"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

func hotstuffID(n int) hotstuff.ID { return hotstuff.ID(n) }

// startReplica serves the ping service for replica id and returns its address.
func startReplica(t *testing.T, id hotstuff.ID, lm latency.Matrix) string {
	t.Helper()
	lis := testutil.CreateTCPListener(t)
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
