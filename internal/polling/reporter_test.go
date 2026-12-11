// reporter_test.go checks that the reporter turns the RTT samples into a signed
// client command with the reporter client ID and increasing sequence numbers,
// and that it submits nothing while it has nothing to report.
// Design: Components 4 (Reporter), Measurement.

package polling

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/relab/hotstuff"
	"github.com/relab/hotstuff/core"
	"github.com/relab/hotstuff/core/logging"
	"github.com/relab/hotstuff/internal/proto/clientpb"
	"github.com/relab/hotstuff/protocol/leaderrotation"
	"github.com/relab/hotstuff/security/crypto"
	"github.com/relab/hotstuff/security/crypto/keygen"
)

// newSigner returns replica 1's crypto.Base. Its configuration holds replica
// 1's own public key, so the same object can also verify replica 1's reports.
// (keygen is used directly: internal/testutil would create an import cycle,
// see startReplica in prober_test.go.)
func newSigner(t *testing.T) crypto.Base {
	t.Helper()
	key, err := keygen.GenerateECDSAPrivateKey()
	if err != nil {
		t.Fatal(err)
	}
	cfg := core.NewRuntimeConfig(1, key)
	cfg.AddReplica(&hotstuff.ReplicaInfo{ID: 1, PubKey: key.Public()})
	base, err := crypto.New(cfg, crypto.NameECDSA)
	if err != nil {
		t.Fatal(err)
	}
	return base
}

// capture returns a submit function that records every command it is given,
// and a pointer to the recorded list. ReportOnce calls submit synchronously,
// so the list can be read right after ReportOnce returns.
func capture() (func(context.Context, *clientpb.Command), *[]*clientpb.Command) {
	var got []*clientpb.Command
	return func(_ context.Context, cmd *clientpb.Command) { got = append(got, cmd) }, &got
}

// One report carries the median RTT to peer 2, decodes as replica 1's signed
// report, and uses client ID 0x80000001; the second report gets the next
// sequence number so the replicas' duplicate filter does not drop it.
func TestReportOnceSubmitsSignedReport(t *testing.T) {
	base := newSigner(t)
	samples := NewSamples(time.Minute)
	samples.Record(2, 70*time.Millisecond, time.Now())
	submit, got := capture()
	r := NewReporter(1, base, samples, submit, time.Second, logging.New("test"))

	r.ReportOnce(t.Context())

	if len(*got) != 1 {
		t.Fatalf("submitted %d commands, want 1", len(*got))
	}
	cmd := (*got)[0]
	if cmd.GetClientID() != 0x80000001 {
		t.Errorf("ClientID = %#x, want 0x80000001", cmd.GetClientID())
	}
	if cmd.GetSequenceNumber() != 1 {
		t.Errorf("SequenceNumber = %d, want 1", cmd.GetSequenceNumber())
	}
	prober, entries, ok := leaderrotation.DecodeReport(base, cmd.GetData())
	if !ok {
		t.Fatal("DecodeReport rejected the report")
	}
	if prober != 1 {
		t.Errorf("prober = %d, want 1", prober)
	}
	want := []leaderrotation.RTTEntry{{Prober: 1, Target: 2, RTT: 70 * time.Millisecond}}
	if !slices.Equal(entries, want) {
		t.Errorf("entries = %v, want %v", entries, want)
	}

	r.ReportOnce(t.Context())

	if len(*got) != 2 {
		t.Fatalf("submitted %d commands, want 2", len(*got))
	}
	if seq := (*got)[1].GetSequenceNumber(); seq != 2 {
		t.Errorf("second SequenceNumber = %d, want 2", seq)
	}
}

// With no fresh samples there is nothing to report: submit is never called,
// and no sequence number is used up, so the first real report is still 1.
func TestReportOnceSkipsWhenNoSamples(t *testing.T) {
	samples := NewSamples(time.Minute)
	submit, got := capture()
	r := NewReporter(1, newSigner(t), samples, submit, time.Second, logging.New("test"))

	r.ReportOnce(t.Context())

	if len(*got) != 0 {
		t.Fatalf("submitted %d commands with no samples, want 0", len(*got))
	}

	samples.Record(2, 70*time.Millisecond, time.Now())
	r.ReportOnce(t.Context())

	if len(*got) != 1 || (*got)[0].GetSequenceNumber() != 1 {
		t.Fatalf("after an empty round, got %v, want one command with SequenceNumber 1", *got)
	}
}
