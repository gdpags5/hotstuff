// This file is the wire format and codec for PoLLiNg RTT reports (design:
// Components 5, Selection rule step 2, Measurement, and the Byzantine
// behaviour table). A replica publishes the RTTs it measured as an ordinary
// client command; every replica later decodes the command from the committed
// block and checks the signature before the report may influence selection.
//
// The codec only authenticates and parses. Which reports count, and who
// leads, is decided by the pure selection core (pollingselect.go); agreement
// on the reports themselves comes from chained HotStuff (reviewers E1 / R2.1).
//
// Command payload layout:
//
//	"PLNG1" || protobuf(RTTReport{Prober, Seq, Entries, Signature})
//
// Signed message layout (what the signature covers):
//
//	"PLNG1" || deterministic protobuf(RTTReport with Signature == nil)
//
// Every replica must rebuild the signed message byte for byte, which is why
// the marshalling is deterministic and the prefix is part of the signature
// (it also separates report signatures from any other signed data).

package leaderrotation

import (
	"bytes"
	"fmt"
	"math"
	"time"

	"github.com/relab/hotstuff"
	"github.com/relab/hotstuff/internal/proto/hotstuffpb"
	"github.com/relab/hotstuff/internal/proto/pollingpb"
	"google.golang.org/protobuf/proto"
)

// reportPrefix tags a client command as a PoLLiNg report so DecodeReport can
// cheaply ignore ordinary commands. "1" is the format version.
var reportPrefix = []byte("PLNG1")

// Signer produces a signature over a message. Go idiom: interfaces are
// satisfied implicitly, so crypto.Base (which has this Sign method) qualifies
// without declaring "implements"; this keeps the codec decoupled from it.
type Signer interface {
	Sign(message []byte) (hotstuff.QuorumSignature, error)
}

// Verifier checks a signature over a message against the configured replica
// keys. crypto.Base satisfies it implicitly.
type Verifier interface {
	Verify(signature hotstuff.QuorumSignature, message []byte) error
}

// TargetRTT is one measurement taken by the local replica: the RTT to Target.
// time.Duration is an int64 count of nanoseconds.
type TargetRTT struct {
	Target hotstuff.ID
	RTT    time.Duration
}

// signedBytes builds the exact byte string that is signed and verified: the
// prefix followed by the deterministic encoding of the report with Signature
// unset. It works on a shallow copy so the caller's report keeps its signature.
// Deterministic marshalling fixes map/field ordering so all replicas agree on
// the bytes (reviewer R1.2: the signature must be checkable by everyone).
func signedBytes(report *pollingpb.RTTReport) ([]byte, error) {
	unsigned := &pollingpb.RTTReport{
		Prober:  report.GetProber(),
		Seq:     report.GetSeq(),
		Entries: report.GetEntries(),
	}
	body, err := proto.MarshalOptions{Deterministic: true}.Marshal(unsigned)
	if err != nil {
		return nil, err
	}
	return append(bytes.Clone(reportPrefix), body...), nil
}

// EncodeReport turns the local RTT measurements into a signed command payload.
// It rejects negative RTTs (a measurement bug) and saturates RTTs above the
// uint32 microsecond range at math.MaxUint32 so one huge sample cannot overflow.
// It deliberately does not de-duplicate targets: DecodeReport voids a report
// with a repeated target, so duplicates must surface as an encoder bug.
func EncodeReport(signer Signer, prober hotstuff.ID, seq uint64, rtts []TargetRTT) ([]byte, error) {
	report := &pollingpb.RTTReport{Prober: uint32(prober), Seq: seq}
	for _, r := range rtts {
		if r.RTT < 0 {
			return nil, fmt.Errorf("polling: negative RTT %v for target %d", r.RTT, r.Target)
		}
		micros := r.RTT.Microseconds() // int64
		if micros > math.MaxUint32 {
			micros = math.MaxUint32
		}
		report.Entries = append(report.Entries, &pollingpb.Measurement{
			Target:    uint32(r.Target),
			RTTMicros: uint32(micros),
		})
	}

	msg, err := signedBytes(report)
	if err != nil {
		return nil, fmt.Errorf("polling: marshal report: %w", err)
	}
	sig, err := signer.Sign(msg)
	if err != nil {
		return nil, fmt.Errorf("polling: sign report: %w", err)
	}
	report.Signature = hotstuffpb.QuorumSignatureToProto(sig)

	body, err := proto.Marshal(report)
	if err != nil {
		return nil, fmt.Errorf("polling: marshal signed report: %w", err)
	}
	return append(bytes.Clone(reportPrefix), body...), nil
}

// DecodeReport parses and authenticates a command payload. ok is false (and
// the other results are zero) when the data is not a report or fails any check:
// missing prefix, bad protobuf, missing or invalid signature, a signer set
// other than exactly {Prober}, or a repeated target. Go idiom: functions
// return several values; the trailing bool "ok" replaces an exception for the
// expected case "this command is not a valid report".
//
// The signer == prober check is the identity binding (reviewer R1.2): a
// replica can only speak for itself. A repeated target voids the whole report
// (reviewer R1.1) so a prober cannot weight one target more than the rest.
// An unknown prober fails inside Verify, because the key lookup uses the
// verifier's replica configuration.
//
// seq is the prober's signed sequence number. The signature covers it, so
// the polling module can keep the highest-seq report per prober and ignore a
// replayed older one (the command envelope around the payload is unsigned,
// so its client ID and sequence number prove nothing).
func DecodeReport(verifier Verifier, data []byte) (prober hotstuff.ID, seq uint64, entries []RTTEntry, ok bool) {
	body, found := bytes.CutPrefix(data, reportPrefix)
	if !found {
		return 0, 0, nil, false
	}
	report := &pollingpb.RTTReport{}
	if err := proto.Unmarshal(body, report); err != nil {
		return 0, 0, nil, false
	}
	if report.GetSignature() == nil {
		return 0, 0, nil, false
	}
	sig := hotstuffpb.QuorumSignatureFromProto(report.GetSignature())
	if sig == nil {
		return 0, 0, nil, false
	}

	prober = hotstuff.ID(report.GetProber())
	signers := sig.Participants()
	if signers.Len() != 1 || !signers.Contains(prober) {
		return 0, 0, nil, false
	}

	msg, err := signedBytes(report)
	if err != nil {
		return 0, 0, nil, false
	}
	if err := verifier.Verify(sig, msg); err != nil {
		return 0, 0, nil, false
	}

	seen := make(map[hotstuff.ID]struct{}, len(report.GetEntries()))
	for _, m := range report.GetEntries() {
		target := hotstuff.ID(m.GetTarget())
		if _, dup := seen[target]; dup {
			return 0, 0, nil, false
		}
		seen[target] = struct{}{}
		entries = append(entries, RTTEntry{
			Prober: prober,
			Target: target,
			RTT:    time.Duration(m.GetRTTMicros()) * time.Microsecond,
		})
	}
	return prober, report.GetSeq(), entries, true
}
