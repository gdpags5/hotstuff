// reporter.go publishes this replica's RTT measurements. Every R it signs a
// snapshot of the samples into a report (leaderrotation.EncodeReport) and
// submits it as an ordinary client command to every replica's client port, so
// whichever replica leads next puts it in a block. Once committed, every
// replica decodes and verifies it in the polling leader-rotation module.
//
// The report travels like any other command, so agreement on it comes from
// chained HotStuff (E1 / R2.1). It is signed with the replica's own key, so
// no replica can submit a report for another (R1.2).
//
// Design: Components 4 (Reporter), Measurement ("Every R the reporter submits
// one report").

package polling

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"sync"
	"sync/atomic"
	"time"

	"github.com/relab/gorums"
	"github.com/relab/hotstuff"
	"github.com/relab/hotstuff/core/logging"
	"github.com/relab/hotstuff/internal/proto/clientpb"
	"github.com/relab/hotstuff/protocol/leaderrotation"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/protobuf/types/known/emptypb"
)

// newReportClientID returns a fresh, unpredictable client ID for one report
// command: the top bit set, so it never equals an experiment client's ID
// (1, 2, ...), and 31 random bits from crypto/rand.
//
// Why a new random ID per report (final review I2): every replica's command
// cache remembers, per client ID, the highest sequence number already
// proposed and drops any command at or below it (clientpb.CommandCache,
// consensus.Proposer.markProposed). The command envelope is not signed, so
// with a predictable ID (say 0x80000000 | replica ID) and growing sequence
// numbers, ONE command {victim's ID, SequenceNumber 2^64-1} from anyone would
// make every replica drop all of the victim's later reports. That would
// break the defence in the design's Byzantine table, row "Leader censors
// reports from its block": reports stay in every replica's command cache
// until proposed, so a later honest leader includes them. With an ID nobody
// can guess in advance and SequenceNumber 1, no command can pre-empt a report
// that has not been sent yet; at most a replica that has seen a report can
// race that single report, and the next one uses a new ID. Which report is
// newest is decided by the signed Seq inside the payload, not by the
// envelope (I1).
//
// ponytail: each report leaves one entry in every replica's per-client
// sequence-number maps (command cache and client server): n new entries per
// R, about 23,000 per hour at n = 32 and R = 5 s, roughly a megabyte. Fine for
// experiment runs; a long-lived deployment would need those maps to forget
// old client IDs.
func newReportClientID() uint32 {
	var b [4]byte
	// crypto/rand.Read never returns an error (since Go 1.24 it aborts the
	// program instead), so the error result can be ignored.
	_, _ = rand.Read(b[:])
	return 0x80000000 | binary.BigEndian.Uint32(b[:])
}

// Reporter periodically submits this replica's signed RTT report.
// It is not safe for concurrent use: Run calls ReportOnce from one goroutine.
type Reporter struct {
	self     hotstuff.ID
	signer   leaderrotation.Signer
	samples  *Samples
	submit   SubmitFunc
	interval time.Duration
	logger   logging.Logger
	nextSeq  uint64 // signed Seq of the next report

	// Counters for the worker's summary line (final review I4). done runs on
	// the submission goroutine while the worker may read them, so they are
	// atomic integers: safe to update and read from several goroutines
	// without a lock.
	submitted atomic.Uint64
	failed    atomic.Uint64
}

// SubmitFunc sends one report command to the replicas without waiting for
// the outcome, and later calls done exactly once with the result: nil once
// f+1 replicas have executed the command, otherwise the error (a timeout when
// ctx ends first). DialReplicaClients builds the real one. Go idiom: a
// function type, like a single-method Java interface.
type SubmitFunc func(ctx context.Context, cmd *clientpb.Command, done func(error))

// ReporterStats counts one reporter's reports (see Reporter.Stats).
type ReporterStats struct {
	// Submitted is the number of reports handed to the replicas.
	Submitted uint64
	// Failed is the number of those not confirmed as executed by f+1
	// replicas within one interval R: an ExecCommand error or timeout. A
	// timed-out report stays in the replicas' command caches and may still
	// be committed and used later, so this counts unconfirmed reports, not
	// lost ones. The report in flight when the replica stops counts too.
	Failed uint64
}

// NewReporter builds the reporter for replica self. signer is the replica's
// crypto.Base (it has the Sign method leaderrotation.Signer asks for), submit
// sends a command to the replicas without blocking (see DialReplicaClients),
// and interval is R, the time between reports.
//
// The first report's signed Seq is the current time in nanoseconds since
// 1970. Every replica keeps only the highest-Seq report per prober (reviewer
// R1.1), so a replica that restarts must not start again at a low Seq, or its
// fresh reports would be ignored as replays of its old ones. Starting at the
// clock needs no stored state: one report per R never catches up with a
// clock that advances 10^9 per second.
func NewReporter(self hotstuff.ID, signer leaderrotation.Signer, samples *Samples, submit SubmitFunc, interval time.Duration, logger logging.Logger) *Reporter {
	return &Reporter{
		self:     self,
		signer:   signer,
		samples:  samples,
		submit:   submit,
		interval: interval,
		logger:   logger,
		nextSeq:  uint64(time.Now().UnixNano()),
	}
}

// ReportOnce signs the current snapshot of the samples and submits it as one
// command under a fresh client ID with sequence number 1 (see
// newReportClientID). The report's signed Seq grows by one per submitted
// report. With no fresh sample there is nothing to say: nothing is submitted
// and no Seq is used up.
// ctx (a context.Context, which carries cancellation and a deadline across
// calls) bounds the submission; Run gives each report one interval.
func (r *Reporter) ReportOnce(ctx context.Context) {
	rtts := r.samples.Snapshot(time.Now())
	if len(rtts) == 0 {
		return
	}
	seq := r.nextSeq
	// Go returns an error as an extra result instead of throwing an exception.
	data, err := leaderrotation.EncodeReport(r.signer, r.self, seq, rtts)
	if err != nil {
		r.logger.Warnf("polling: cannot encode RTT report: %v", err)
		return
	}
	r.nextSeq = seq + 1
	r.submitted.Add(1)
	r.submit(ctx, &clientpb.Command{
		ClientID:       newReportClientID(),
		SequenceNumber: 1,
		Data:           data,
	}, func(err error) { r.recordResult(seq, err) })
}

// recordResult counts a report the replicas did not confirm and logs why at
// debug level. A failed report is not retried: the next one, R later,
// replaces it anyway. It runs on the submission goroutine.
func (r *Reporter) recordResult(seq uint64, err error) {
	if err == nil {
		return
	}
	r.failed.Add(1)
	r.logger.Debugf("polling: report seq=%d not confirmed by f+1 replicas: %v", seq, err)
}

// Stats returns the report counters. Read them after DialReplicaClients'
// closeFn has returned to get final values; before that, a report still in
// flight may yet be counted as failed.
func (r *Reporter) Stats() ReporterStats {
	return ReporterStats{Submitted: r.submitted.Load(), Failed: r.failed.Load()}
}

// Run submits a report every interval until ctx is cancelled. It blocks, so
// callers start it in its own goroutine (a lightweight thread). The first
// report waits one interval, giving the prober time to collect samples.
// ctx.Done() and ticker.C are channels: ctx.Done() is closed on cancellation,
// and the ticker delivers a value every interval.
//
// Each submission gets its own context that times out after one interval, so
// a report the replicas never answer is abandoned before the next one is sent
// and unanswered calls cannot pile up. cancel holds the previous report's
// cancel function (calling a context.CancelFunc ends the context and releases
// its timer); it is called at the next tick and when Run returns.
func (r *Reporter) Run(ctx context.Context) {
	ticker := time.NewTicker(r.interval)
	// defer runs ticker.Stop when Run returns, like a finally block.
	defer ticker.Stop()
	cancel := context.CancelFunc(func() {}) // nothing to cancel before the first report
	for {
		select { // like a switch over channel events: whichever happens first wins
		case <-ctx.Done():
			cancel()
			return
		case <-ticker.C:
			cancel()
			cancel = r.reportWithin(ctx, r.interval)
		}
	}
}

// reportWithin runs ReportOnce with a context that ends after d, and returns
// that context's cancel function for the caller to call later. It must not be
// called here: the submission runs in the background and would be aborted.
func (r *Reporter) reportWithin(ctx context.Context, d time.Duration) context.CancelFunc {
	reportCtx, cancel := context.WithTimeout(ctx, d)
	r.ReportOnce(reportCtx)
	return cancel
}

// reportQSpec is the quorum specification for report submissions: like the
// experiment client's, a report counts as accepted once f+1 replicas have
// executed it, since at least one of them is correct.
type reportQSpec struct {
	faulty int
}

// reportQSpec satisfies clientpb.QuorumSpec implicitly (Go has no
// "implements"); this line makes the compiler check it.
var _ clientpb.QuorumSpec = (*reportQSpec)(nil)

// ExecCommandQF accepts f+1 replies. The bool result says whether enough
// replies have arrived; this is how gorums quorum functions signal "done".
func (q *reportQSpec) ExecCommandQF(_ *clientpb.Command, replies map[uint32]*emptypb.Empty) (*emptypb.Empty, bool) {
	if len(replies) < q.faulty+1 {
		return nil, false
	}
	return &emptypb.Empty{}, true
}

// DialReplicaClients connects to the client port of every replica in
// replicas, the way an experiment client does, and returns:
//   - submit, which sends a command to all of them in a new goroutine and
//     returns at once, so the reporter's loop never waits on the network;
//     the call ends when f+1 replicas have executed the command or ctx ends,
//     and its outcome goes to done;
//   - closeFn, which waits for the calls still running, then closes the
//     connections. Call it after the last submit and after cancelling the
//     contexts given to submit (otherwise it waits for them to time out);
//     once it returns, done has run for every submitted command.
//
// creds must match the replicas' client ports: TLS in a TLS run, otherwise
// insecure.
func DialReplicaClients(replicas []hotstuff.ReplicaInfo, creds credentials.TransportCredentials) (submit SubmitFunc, closeFn func(), err error) {
	mgr := clientpb.NewManager(gorums.WithGrpcDialOptions(grpc.WithTransportCredentials(creds)))
	nodes := make(map[string]uint32, len(replicas)) // address -> replica ID
	for _, r := range replicas {
		nodes[r.Address] = uint32(r.ID)
	}
	cfg, err := mgr.NewConfiguration(&reportQSpec{faulty: hotstuff.NumFaulty(len(replicas))}, gorums.WithNodeMap(nodes))
	if err != nil {
		mgr.Close()
		return nil, nil, err
	}
	var inflight sync.WaitGroup // counts the calls still running
	submit = func(ctx context.Context, cmd *clientpb.Command, done func(error)) {
		// inflight.Go runs the function in a new goroutine and counts it
		// until it returns.
		inflight.Go(func() {
			_, err := cfg.ExecCommand(ctx, cmd).Get()
			done(err)
		})
	}
	closeFn = func() {
		inflight.Wait()
		mgr.Close()
	}
	return submit, closeFn, nil
}
