// Tests for the PoLLiNg RTT report codec (design: Components 5, Byzantine
// behaviour table). They use real signatures from every supported scheme so
// that the "sign, publish in a block, verify on every replica" path is checked
// end to end, not against a mock.

package leaderrotation_test

import (
	"bytes"
	"testing"
	"time"

	"github.com/relab/hotstuff"
	"github.com/relab/hotstuff/core"
	"github.com/relab/hotstuff/internal/proto/pollingpb"
	"github.com/relab/hotstuff/internal/testutil"
	"github.com/relab/hotstuff/protocol/leaderrotation"
	"github.com/relab/hotstuff/security/crypto"
	"google.golang.org/protobuf/proto"
)

// newBases builds one crypto.Base per replica 1..n, all sharing the same
// public keys, like a real deployment where every replica knows every peer's
// key. Go idiom: the returned map is keyed by replica ID (a Java HashMap).
func newBases(t *testing.T, name string, n int) map[hotstuff.ID]crypto.Base {
	t.Helper()
	keys := make(map[hotstuff.ID]hotstuff.PrivateKey)
	for i := 1; i <= n; i++ {
		keys[hotstuff.ID(i)] = testutil.GenerateKey(t, name)
	}
	bases := make(map[hotstuff.ID]crypto.Base)
	configs := make(map[hotstuff.ID]*core.RuntimeConfig)
	for id := range keys {
		cfg := core.NewRuntimeConfig(id, keys[id])
		for rid, k := range keys {
			cfg.AddReplica(&hotstuff.ReplicaInfo{ID: rid, PubKey: k.Public()})
		}
		base, err := crypto.New(cfg, name)
		if err != nil {
			t.Fatalf("crypto.New(%s): %v", name, err)
		}
		bases[id], configs[id] = base, cfg
	}
	// BLS12 verifies a peer's key only after checking its proof-of-possession,
	// which crypto.New publishes in connection metadata. Real replicas swap
	// it during connection setup; here we copy it across directly.
	for id, src := range configs {
		for other, cfg := range configs {
			if other == id {
				continue
			}
			if err := cfg.SetReplicaMetadata(id, src.ConnectionMetadata()); err != nil {
				t.Fatalf("SetReplicaMetadata: %v", err)
			}
		}
	}
	return bases
}

// mustEncode encodes a report with sequence number 1 and fails the test on
// error.
func mustEncode(t *testing.T, s leaderrotation.Signer, prober hotstuff.ID, rtts []leaderrotation.TargetRTT) []byte {
	t.Helper()
	return mustEncodeSeq(t, s, prober, 1, rtts)
}

// mustEncodeSeq encodes a report with the given sequence number and fails the
// test on error.
func mustEncodeSeq(t *testing.T, s leaderrotation.Signer, prober hotstuff.ID, seq uint64, rtts []leaderrotation.TargetRTT) []byte {
	t.Helper()
	data, err := leaderrotation.EncodeReport(s, prober, seq, rtts)
	if err != nil {
		t.Fatalf("EncodeReport: %v", err)
	}
	return data
}

var sampleRTTs = []leaderrotation.TargetRTT{
	{Target: 2, RTT: 70 * time.Millisecond},
	{Target: 3, RTT: 75 * time.Millisecond},
	{Target: 4, RTT: 220 * time.Millisecond},
}

// TestReportRoundTrip: a report signed by replica 1 decodes at replica 3 with
// the prober, sequence number and entries intact, for ECDSA, EdDSA and
// BLS12-381.
func TestReportRoundTrip(t *testing.T) {
	for _, name := range []string{crypto.NameECDSA, crypto.NameEDDSA, crypto.NameBLS12} {
		t.Run(name, func(t *testing.T) {
			bases := newBases(t, name, 4)
			data := mustEncodeSeq(t, bases[1], 1, 77, sampleRTTs)
			prober, seq, entries, ok := leaderrotation.DecodeReport(bases[3], data)
			if !ok || prober != 1 || seq != 77 {
				t.Fatalf("DecodeReport = prober %d, seq %d, ok %v; want 1, 77, true", prober, seq, ok)
			}
			want := []leaderrotation.RTTEntry{
				{Prober: 1, Target: 2, RTT: 70 * time.Millisecond},
				{Prober: 1, Target: 3, RTT: 75 * time.Millisecond},
				{Prober: 1, Target: 4, RTT: 220 * time.Millisecond},
			}
			if len(entries) != len(want) {
				t.Fatalf("got %d entries, want %d", len(entries), len(want))
			}
			for i := range want {
				if entries[i] != want[i] {
					t.Errorf("entry %d = %+v, want %+v", i, entries[i], want[i])
				}
			}
		})
	}
}

// TestDecodeRejectsTampering: any change to the bytes must void the report.
func TestDecodeRejectsTampering(t *testing.T) {
	bases := newBases(t, crypto.NameECDSA, 4)
	data := mustEncode(t, bases[1], 1, sampleRTTs)
	data[len(data)-1] ^= 0xff
	if _, _, _, ok := leaderrotation.DecodeReport(bases[3], data); ok {
		t.Fatal("tampered report was accepted")
	}
}

// resign parses a signed report payload, lets edit change the parsed report,
// and re-encodes it with the ORIGINAL signature, the way an attacker would
// try to reuse a valid signature on altered content.
func resign(t *testing.T, data []byte, edit func(*pollingpb.RTTReport)) []byte {
	t.Helper()
	body, ok := bytes.CutPrefix(data, []byte("PLNG1"))
	if !ok {
		t.Fatal("payload has no PLNG1 prefix")
	}
	report := &pollingpb.RTTReport{}
	if err := proto.Unmarshal(body, report); err != nil {
		t.Fatal(err)
	}
	edit(report)
	out, err := proto.Marshal(report)
	if err != nil {
		t.Fatal(err)
	}
	return append([]byte("PLNG1"), out...)
}

// TestDecodeSignatureCoversSeqAndEntries pins what the signature covers
// (reviewers R1.1 / R1.2): changing an entry's target or RTT, or the
// sequence number, while keeping the old signature must void the report.
// Otherwise anyone could replay a signed report under a higher Seq, or
// alter its RTTs, without the prober's key. The unchanged control case
// shows the rejection comes from the signature check, not from re-encoding.
func TestDecodeSignatureCoversSeqAndEntries(t *testing.T) {
	bases := newBases(t, crypto.NameECDSA, 4)
	data := mustEncodeSeq(t, bases[1], 1, 5, sampleRTTs)
	if _, _, _, ok := leaderrotation.DecodeReport(bases[3], resign(t, data, func(*pollingpb.RTTReport) {})); !ok {
		t.Fatal("control: the re-encoded, unchanged report was rejected")
	}
	for name, edit := range map[string]func(*pollingpb.RTTReport){
		"seq":    func(r *pollingpb.RTTReport) { r.Seq = 6 },
		"rtt":    func(r *pollingpb.RTTReport) { r.Entries[0].RTTMicros = 1 },
		"target": func(r *pollingpb.RTTReport) { r.Entries[2].Target = 1 },
		"drop":   func(r *pollingpb.RTTReport) { r.Entries = r.Entries[:2] },
	} {
		if _, _, _, ok := leaderrotation.DecodeReport(bases[3], resign(t, data, edit)); ok {
			t.Errorf("%s changed under the old signature, but the report was accepted", name)
		}
	}
}

// TestDecodeRejectsWrongSigner: replica 2 cannot publish a report as replica 1.
func TestDecodeRejectsWrongSigner(t *testing.T) {
	bases := newBases(t, crypto.NameECDSA, 4)
	data := mustEncode(t, bases[2], 1, sampleRTTs)
	if _, _, _, ok := leaderrotation.DecodeReport(bases[3], data); ok {
		t.Fatal("report signed by another replica was accepted")
	}
}

// TestDecodeRejectsUnknownProber: replica 9 signs with its own key and claims
// to be the prober, so the signer check passes; the report must still fail
// because 9 is not in the verifier's configuration (and must not panic).
func TestDecodeRejectsUnknownProber(t *testing.T) {
	bases := newBases(t, crypto.NameECDSA, 4)
	key9 := testutil.GenerateKey(t, crypto.NameECDSA)
	cfg9 := core.NewRuntimeConfig(9, key9)
	cfg9.AddReplica(&hotstuff.ReplicaInfo{ID: 9, PubKey: key9.Public()})
	base9, err := crypto.New(cfg9, crypto.NameECDSA)
	if err != nil {
		t.Fatal(err)
	}
	data := mustEncode(t, base9, 9, sampleRTTs)
	if _, _, _, ok := leaderrotation.DecodeReport(bases[1], data); ok {
		t.Fatal("report from a replica outside the configuration was accepted")
	}
}

// TestDecodeRejectsRepeatedTarget: a repeated target voids the whole report
// (reviewer R1.1: stops one prober double-counting a target).
func TestDecodeRejectsRepeatedTarget(t *testing.T) {
	bases := newBases(t, crypto.NameECDSA, 4)
	data := mustEncode(t, bases[1], 1, []leaderrotation.TargetRTT{
		{Target: 2, RTT: 10 * time.Millisecond},
		{Target: 2, RTT: 20 * time.Millisecond},
	})
	if _, _, _, ok := leaderrotation.DecodeReport(bases[3], data); ok {
		t.Fatal("report with a repeated target was accepted")
	}
}

// TestDecodeIgnoresNonReports: ordinary client commands and garbage are
// rejected quietly, never with a panic.
func TestDecodeIgnoresNonReports(t *testing.T) {
	bases := newBases(t, crypto.NameECDSA, 4)
	for _, data := range [][]byte{
		[]byte("hello"),
		[]byte("PLNG1"),
		append([]byte("PLNG1"), 0xff, 0x00, 0x13),
	} {
		if _, _, _, ok := leaderrotation.DecodeReport(bases[3], data); ok {
			t.Errorf("%q was accepted as a report", data)
		}
	}
}

// TestEncodeRejectsNegativeRTT: a negative duration is a measurement bug.
func TestEncodeRejectsNegativeRTT(t *testing.T) {
	bases := newBases(t, crypto.NameECDSA, 4)
	_, err := leaderrotation.EncodeReport(bases[1], 1, 1, []leaderrotation.TargetRTT{{Target: 2, RTT: -time.Millisecond}})
	if err == nil {
		t.Fatal("expected an error for a negative RTT")
	}
}

// TestEncodeCapsHugeRTT: RTTs beyond the uint32 microsecond range saturate.
func TestEncodeCapsHugeRTT(t *testing.T) {
	bases := newBases(t, crypto.NameECDSA, 4)
	data := mustEncode(t, bases[1], 1, []leaderrotation.TargetRTT{{Target: 2, RTT: 100 * time.Hour}})
	_, _, entries, ok := leaderrotation.DecodeReport(bases[3], data)
	if !ok || len(entries) != 1 {
		t.Fatalf("decode failed: ok=%v entries=%v", ok, entries)
	}
	if want := 4294967295 * time.Microsecond; entries[0].RTT != want {
		t.Errorf("RTT = %v, want %v", entries[0].RTT, want)
	}
}
