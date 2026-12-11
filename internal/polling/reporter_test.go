// reporter_test.go checks that the reporter turns the RTT samples into a signed
// client command with a fresh client ID and an increasing signed Seq, and that
// it submits nothing while it has nothing to report.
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

// decodeSeq decodes cmd as replica 1's signed report and returns its signed
// sequence number, failing the test if the report does not verify.
func decodeSeq(t *testing.T, v leaderrotation.Verifier, cmd *clientpb.Command) uint64 {
	t.Helper()
	_, seq, _, ok := leaderrotation.DecodeReport(v, cmd.GetData())
	if !ok {
		t.Fatal("DecodeReport rejected the report")
	}
	return seq
}

// One report carries the median RTT to peer 2 and decodes as replica 1's
// signed report. Its signed Seq starts at the reporter's creation time in
// nanoseconds, so a restarted replica (a new Reporter) continues above every
// Seq it signed before and its reports are not mistaken for replays (I1); the
// second report gets the next Seq.
func TestReportOnceSubmitsSignedReport(t *testing.T) {
	base := newSigner(t)
	samples := NewSamples(time.Minute)
	samples.Record(2, 70*time.Millisecond, time.Now())
	submit, got := capture()
	before := uint64(time.Now().UnixNano())
	r := NewReporter(1, base, samples, submit, time.Second, logging.New("test"))
	after := uint64(time.Now().UnixNano())

	r.ReportOnce(t.Context())

	if len(*got) != 1 {
		t.Fatalf("submitted %d commands, want 1", len(*got))
	}
	cmd := (*got)[0]
	prober, seq1, entries, ok := leaderrotation.DecodeReport(base, cmd.GetData())
	if !ok {
		t.Fatal("DecodeReport rejected the report")
	}
	if prober != 1 {
		t.Errorf("prober = %d, want 1", prober)
	}
	if seq1 < before || seq1 > after {
		t.Errorf("first Seq = %d, want the creation time in ns, within [%d, %d]", seq1, before, after)
	}
	want := []leaderrotation.RTTEntry{{Prober: 1, Target: 2, RTT: 70 * time.Millisecond}}
	if !slices.Equal(entries, want) {
		t.Errorf("entries = %v, want %v", entries, want)
	}

	r.ReportOnce(t.Context())

	if len(*got) != 2 {
		t.Fatalf("submitted %d commands, want 2", len(*got))
	}
	if seq2 := decodeSeq(t, base, (*got)[1]); seq2 != seq1+1 {
		t.Errorf("second Seq = %d, want %d", seq2, seq1+1)
	}
}

// I2: every report command carries a fresh, unpredictable client ID with the
// top bit set (apart from the experiment clients' 1, 2, ...) and sequence
// number 1, so no command sent in advance can make the replicas' command
// caches drop a later report as a duplicate.
func TestReportCommandsUseFreshClientIDs(t *testing.T) {
	samples := NewSamples(time.Minute)
	samples.Record(2, 70*time.Millisecond, time.Now())
	submit, got := capture()
	r := NewReporter(1, newSigner(t), samples, submit, time.Second, logging.New("test"))

	const reports = 20
	for range reports {
		r.ReportOnce(t.Context())
	}

	if len(*got) != reports {
		t.Fatalf("submitted %d commands, want %d", len(*got), reports)
	}
	seen := make(map[uint32]bool)
	for i, cmd := range *got {
		id := cmd.GetClientID()
		if id&0x80000000 == 0 {
			t.Errorf("command %d: ClientID %#x lacks the top bit", i, id)
		}
		if seen[id] {
			t.Errorf("command %d: ClientID %#x reused", i, id)
		}
		seen[id] = true
		if cmd.GetSequenceNumber() != 1 {
			t.Errorf("command %d: SequenceNumber = %d, want 1", i, cmd.GetSequenceNumber())
		}
	}
}

// With no fresh samples there is nothing to report: submit is never called,
// and no sequence number is used up, so the first real report still carries
// the starting Seq.
func TestReportOnceSkipsWhenNoSamples(t *testing.T) {
	base := newSigner(t)
	samples := NewSamples(time.Minute)
	submit, got := capture()
	r := NewReporter(1, base, samples, submit, time.Second, logging.New("test"))
	first := r.nextSeq

	r.ReportOnce(t.Context())

	if len(*got) != 0 {
		t.Fatalf("submitted %d commands with no samples, want 0", len(*got))
	}

	samples.Record(2, 70*time.Millisecond, time.Now())
	r.ReportOnce(t.Context())

	if len(*got) != 1 {
		t.Fatalf("after an empty round, submitted %d commands, want 1", len(*got))
	}
	if seq := decodeSeq(t, base, (*got)[0]); seq != first {
		t.Fatalf("after an empty round, Seq = %d, want the starting Seq %d", seq, first)
	}
}
