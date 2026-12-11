package orchestration

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/relab/hotstuff"
	"github.com/relab/hotstuff/client"
	"github.com/relab/hotstuff/core"
	"github.com/relab/hotstuff/core/eventloop"
	"github.com/relab/hotstuff/core/logging"
	"github.com/relab/hotstuff/internal/latency"
	"github.com/relab/hotstuff/internal/polling"
	"github.com/relab/hotstuff/internal/proto/orchestrationpb"
	"github.com/relab/hotstuff/internal/proto/pollingpb"
	"github.com/relab/hotstuff/internal/protostream"
	"github.com/relab/hotstuff/internal/tree"
	"github.com/relab/hotstuff/metrics"
	"github.com/relab/hotstuff/metrics/types"
	"github.com/relab/hotstuff/network"
	"github.com/relab/hotstuff/protocol"
	"github.com/relab/hotstuff/replica"
	"github.com/relab/hotstuff/security/crypto"
	"github.com/relab/hotstuff/security/crypto/keygen"
	"github.com/relab/hotstuff/server"
	"github.com/relab/hotstuff/wiring"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	// imported modules
	"github.com/relab/hotstuff/protocol/comm"
	"github.com/relab/hotstuff/protocol/consensus"
	"github.com/relab/hotstuff/protocol/leaderrotation"
	"github.com/relab/hotstuff/protocol/rules"
	"github.com/relab/hotstuff/protocol/rules/byzantine"
	"github.com/relab/hotstuff/protocol/synchronizer"
)

// Worker starts and runs clients and replicas based on commands from the controller.
type Worker struct {
	send *protostream.Writer
	recv *protostream.Reader

	metricsLogger       metrics.Logger
	metrics             []string
	measurementInterval time.Duration

	replicas map[hotstuff.ID]*replica.Replica
	clients  map[client.ID]*client.Client
	// polling holds the PoLLiNg prober/reporter state of each replica that
	// uses the "polling" leader rotation; other replicas have no entry.
	polling map[hotstuff.ID]*pollingReplica
}

// Run runs the worker until it receives a command to quit.
func (w *Worker) Run() error {
	for {
		msg, err := w.recv.ReadAny()
		if err != nil {
			return err
		}

		var res proto.Message
		switch req := msg.(type) {
		case *orchestrationpb.CreateReplicaRequest:
			res, err = w.createReplicas(req)
		case *orchestrationpb.StartReplicaRequest:
			res, err = w.startReplicas(req)
		case *orchestrationpb.StopReplicaRequest:
			res, err = w.stopReplicas(req)
		case *orchestrationpb.StartClientRequest:
			res, err = w.startClients(req)
		case *orchestrationpb.StopClientRequest:
			res, err = w.stopClients(req)
		case *orchestrationpb.QuitRequest:
			return nil
		}

		if err != nil {
			s, _ := status.FromError(err)
			res = s.Proto()
		}

		err = w.send.WriteAny(res)
		if err != nil {
			return err
		}
	}
}

// NewWorker returns a new worker.
func NewWorker(send *protostream.Writer, recv *protostream.Reader, dl metrics.Logger, metrics []string, measurementInterval time.Duration) Worker {
	return Worker{
		send:                send,
		recv:                recv,
		metricsLogger:       dl,
		metrics:             metrics,
		measurementInterval: measurementInterval,
		replicas:            make(map[hotstuff.ID]*replica.Replica),
		clients:             make(map[client.ID]*client.Client),
		polling:             make(map[hotstuff.ID]*pollingReplica),
	}
}

func (w *Worker) createReplicas(req *orchestrationpb.CreateReplicaRequest) (*orchestrationpb.CreateReplicaResponse, error) {
	resp := &orchestrationpb.CreateReplicaResponse{Replicas: make(map[uint32]*orchestrationpb.ReplicaInfo)}
	for _, cfg := range req.GetReplicas() {
		r, err := w.createReplica(cfg)
		if err != nil {
			return nil, fmt.Errorf("failed to create replica: %w", err)
		}

		// set up listeners and get the ports
		replicaListener, err := net.Listen("tcp", ":0")
		if err != nil {
			return nil, fmt.Errorf("failed to create listener: %w", err)
		}
		clientListener, err := net.Listen("tcp", ":0")
		if err != nil {
			return nil, fmt.Errorf("failed to create listener: %w", err)
		}
		r.StartServers(replicaListener, clientListener)
		w.replicas[hotstuff.ID(cfg.GetID())] = r

		resp.Replicas[cfg.GetID()] = &orchestrationpb.ReplicaInfo{
			ID:          cfg.GetID(),
			PublicKey:   cfg.GetPublicKey(),
			ReplicaPort: uint32(replicaListener.Addr().(*net.TCPAddr).Port),
			ClientPort:  uint32(clientListener.Addr().(*net.TCPAddr).Port),
		}
	}
	return resp, nil
}

func (w *Worker) createReplica(opts *orchestrationpb.ReplicaOpts) (*replica.Replica, error) {
	w.metricsLogger.Log(opts)
	// get private key and certificates
	privKey, err := keygen.ParsePrivateKey(opts.GetPrivateKey())
	if err != nil {
		return nil, err
	}
	// setup core - used in replica and measurement framework
	runtimeOpts := []core.RuntimeOption{
		core.WithCache(100), // TODO: consider making this configurable
	}
	if opts.KauriEnabled() {
		runtimeOpts = append(runtimeOpts, core.WithKauriTree(newTree(opts)))
	}
	if opts.GetConsensus() == rules.NameFastHotStuff {
		// Use aggregated quorum certificates for Fast-HotStuff: https://arxiv.org/abs/2010.11454
		runtimeOpts = append(runtimeOpts, core.WithAggregateQC())
	}
	runtimeOpts = append(runtimeOpts, core.WithSharedRandomSeed(opts.GetSharedSeed()))
	depsCore := wiring.NewCore(opts.HotstuffID(), "hs", privKey, runtimeOpts...)
	// check if measurements should be enabled
	if w.measurementInterval > 0 {
		// Initializes the metrics modules internally.
		err = metrics.Enable(
			depsCore.EventLoop(),
			depsCore.Logger(),
			w.metricsLogger,
			depsCore.RuntimeCfg().ID(),
			w.measurementInterval,
			w.metrics...,
		)
		if err != nil {
			return nil, err
		}
	}
	creds := insecure.NewCredentials()
	// setup replica
	replicaOpts := []replica.Option{}
	if opts.GetUseTLS() {
		certificate, err := tls.X509KeyPair(opts.GetCertificate(), opts.GetCertificateKey())
		if err != nil {
			return nil, err
		}
		rootCAs := x509.NewCertPool()
		rootCAs.AppendCertsFromPEM(opts.GetCertificateAuthority())
		creds = credentials.NewTLS(&tls.Config{ // overwrite creds to a secure TLS version
			RootCAs:      rootCAs,
			Certificates: []tls.Certificate{certificate},
		})
		replicaOpts = append(replicaOpts, replica.WithTLS(certificate, rootCAs, creds))
	}
	replicaOpts = append(replicaOpts,
		replica.WithServerOptions(server.WithLatencies(opts.HotstuffID(), opts.GetLocations())),
	)
	sender := network.NewGorumsSender(
		depsCore.EventLoop(),
		depsCore.Logger(),
		depsCore.RuntimeCfg(),
		creds,
	)
	depsCore.Logger().Debugf("Initializing module (crypto): %s", opts.GetCrypto())
	base, err := crypto.New(
		depsCore.RuntimeCfg(),
		opts.GetCrypto(),
	)
	if err != nil {
		return nil, err
	}
	if opts.GetLeaderRotation() == leaderrotation.NamePolling {
		// PoLLiNg: the replica server must answer pings, and startReplicas
		// later needs the sender, key and samples to run the prober/reporter.
		w.polling[opts.HotstuffID()] = newPollingReplica(opts, sender, base, depsCore.Logger())
		replicaOpts = append(replicaOpts, replica.WithServerOptions(server.WithPolling()))
	}
	depsSecure := wiring.NewSecurity(
		depsCore.EventLoop(),
		depsCore.Logger(),
		depsCore.RuntimeCfg(),
		sender,
		base,
	)

	consensusRules, viewStates, leaderRotation, comm, viewDuration, err := initConsensusModules(depsCore, depsSecure, sender, base, opts)
	if err != nil {
		return nil, err
	}
	if pr, ok := w.polling[opts.HotstuffID()]; ok {
		// Keep the module for the summary line (see logSummary). Go idiom: a
		// type assertion x.(T) with ", ok" checks the interface's concrete
		// type, like Java's instanceof plus cast, and never panics.
		pr.module, _ = leaderRotation.(*leaderrotation.Polling)
	}
	return replica.New(
		depsCore,
		depsSecure,
		sender,
		viewStates,
		comm,
		leaderRotation,
		consensusRules,
		viewDuration,
		synchronizer.NewTimeoutRuler(depsCore.RuntimeCfg(), depsSecure.Authority()),
		opts.GetBatchSize(),
		replicaOpts...,
	)
}

func initConsensusModules(
	depsCore *wiring.Core,
	depsSecure *wiring.Security,
	sender *network.GorumsSender,
	base crypto.Base,
	opts *orchestrationpb.ReplicaOpts,
) (
	consensus.Ruleset,
	*protocol.ViewStates,
	leaderrotation.LeaderRotation,
	comm.Communication,
	synchronizer.ViewDuration,
	error,
) {
	depsCore.Logger().Debugf("Initializing module (consensus rules): %s", opts.GetConsensus())
	consensusRules, err := rules.New(
		depsCore.Logger(),
		depsCore.RuntimeCfg(),
		depsSecure.Blockchain(),
		opts.GetConsensus(),
	)
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}
	if byzStrategy := opts.GetByzantineStrategy(); byzStrategy != "" {
		depsCore.Logger().Debugf("Initializing module (byzantine strategy): %s", byzStrategy)
		byz, err := byzantine.Wrap(
			depsCore.RuntimeCfg(),
			depsSecure.Blockchain(),
			consensusRules,
			byzStrategy,
		)
		if err != nil {
			return nil, nil, nil, nil, nil, err
		}
		consensusRules = byz
	}
	viewStates, err := protocol.NewViewStates(
		depsSecure.Blockchain(),
		depsSecure.Authority(),
	)
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}
	depsCore.Logger().Debugf("Initializing module (leader rotation): %s", opts.GetLeaderRotation())
	leaderRotation, err := leaderrotation.New(
		depsCore.Logger(),
		depsCore.RuntimeCfg(),
		depsSecure.Blockchain(),
		viewStates,
		opts.GetLeaderRotation(),
		consensusRules.ChainLength(),
		base, // crypto.Base verifies the signed RTT reports (polling only)
		// 0 lets the polling module use its 2f+1 default; other modules ignore it.
		leaderrotation.PollingOptions{MinReports: int(opts.GetPollingMinReports())},
	)
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}
	depsCore.Logger().Debugf("Initializing module (communication): %s", opts.GetCommunication())
	comm, err := comm.New(
		depsCore.Logger(),
		depsCore.EventLoop(),
		depsCore.RuntimeCfg(),
		depsSecure.Blockchain(),
		depsSecure.Authority(),
		sender,
		leaderRotation,
		viewStates,
		opts.GetCommunication(),
	)
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}
	var viewDuration synchronizer.ViewDuration
	if opts.GetFixedTimeout().AsDuration() > 0 {
		viewDuration = synchronizer.NewFixedDuration(opts.GetFixedTimeout().AsDuration())
	} else {
		viewDuration = synchronizer.NewDynamicDuration(
			opts.GetTimeoutSamples(),
			opts.GetInitialTimeout().AsDuration(),
			opts.GetMaxTimeout().AsDuration(),
			opts.GetTimeoutMultiplier(),
		)
	}
	return consensusRules, viewStates, leaderRotation, comm, viewDuration, nil
}

// newTree creates a new tree based on the provided options. It uses the aggregation
// time option to determine the delay mode and initializes the tree with the specified
// branch factor, locations, position IDs, and delta duration.
func newTree(opts *orchestrationpb.ReplicaOpts) *tree.Tree {
	delayMode := tree.DelayTypeNone
	if opts.GetAggregationTime() {
		delayMode = tree.DelayTypeAggregation
	}
	return tree.NewDelayed(
		opts.HotstuffID(),
		delayMode,
		int(opts.GetBranchFactor()),
		latency.MatrixFrom(opts.GetLocations()),
		opts.TreePositionIDs(),
		opts.GetTreeDelta().AsDuration(),
	)
}

func (w *Worker) startReplicas(req *orchestrationpb.StartReplicaRequest) (*orchestrationpb.StartReplicaResponse, error) {
	for _, id := range req.ReplicaIDs() {
		replica, ok := w.replicas[id]
		if !ok {
			return nil, status.Errorf(codes.NotFound, "The replica with ID %d was not found.", id)
		}
		cfg, err := getConfiguration(req.GetConfiguration(), false)
		if err != nil {
			return nil, err
		}
		err = replica.Connect(cfg)
		if err != nil {
			return nil, err
		}
		// PoLLiNg: the prober pings over the connections Connect just made.
		if pr, ok := w.polling[id]; ok {
			if err := pr.start(id, req.GetConfiguration()); err != nil {
				return nil, err
			}
		}

		defer func(id hotstuff.ID) {
			w.metricsLogger.Log(&types.StartEvent{Event: types.NewReplicaEvent(id, time.Now())})
			replica.Start()
		}(id)
	}
	return &orchestrationpb.StartReplicaResponse{}, nil
}

func (w *Worker) stopReplicas(req *orchestrationpb.StopReplicaRequest) (*orchestrationpb.StopReplicaResponse, error) {
	res := &orchestrationpb.StopReplicaResponse{
		Hashes: make(map[uint32][]byte),
		Counts: make(map[uint32]uint32),
	}
	for _, id := range req.GetIDs() {
		r, ok := w.replicas[hotstuff.ID(id)]
		if !ok {
			return nil, status.Errorf(codes.NotFound, "The replica with id %d was not found.", id)
		}
		// PoLLiNg: stop probing and reporting before r.Stop closes the
		// connections the pings use.
		pr, isPolling := w.polling[hotstuff.ID(id)]
		if isPolling {
			pr.stop()
		}
		r.Stop()
		if isPolling {
			// After r.Stop no more views run, so the counters are final.
			pr.logSummary(hotstuff.ID(id))
		}
		res.Hashes[id] = r.GetHash()
		res.Counts[id] = r.GetCmdCount()
		// TODO: return test results
	}
	return res, nil
}

func (w *Worker) startClients(req *orchestrationpb.StartClientRequest) (*orchestrationpb.StartClientResponse, error) {
	ca := req.GetCertificateAuthority()
	cp := x509.NewCertPool()
	cp.AppendCertsFromPEM(ca)
	for _, opts := range req.GetClients() {
		w.metricsLogger.Log(opts)

		c := client.Config{
			TLS:              opts.GetUseTLS(),
			RootCAs:          cp,
			MaxConcurrent:    opts.GetMaxConcurrent(),
			PayloadSize:      opts.GetPayloadSize(),
			Input:            io.NopCloser(rand.Reader),
			RateLimit:        opts.GetRateLimit(),
			RateStep:         opts.GetRateStep(),
			RateStepInterval: opts.GetRateStepInterval().AsDuration(),
			Timeout:          opts.GetTimeout().AsDuration(),
		}
		logger := logging.New("cli" + opts.ClientIDString())
		eventLoop := eventloop.New(logger, 1000)

		if w.measurementInterval > 0 {
			err := metrics.Enable(
				eventLoop,
				logger,
				w.metricsLogger,
				opts.ClientID(),
				w.measurementInterval,
				w.metrics...,
			)
			if err != nil {
				return nil, err
			}
		}

		cli := client.New(
			eventLoop,
			logger,
			opts.ClientID(),
			c,
		)
		cfg, err := getConfiguration(req.GetConfiguration(), true)
		if err != nil {
			return nil, err
		}
		err = cli.Connect(cfg)
		if err != nil {
			return nil, err
		}
		cli.Start()
		w.metricsLogger.Log(&types.StartEvent{Event: types.NewClientEvent(opts.ClientID(), time.Now())})
		w.clients[opts.ClientID()] = cli
	}
	return &orchestrationpb.StartClientResponse{}, nil
}

func (w *Worker) stopClients(req *orchestrationpb.StopClientRequest) (*orchestrationpb.StopClientResponse, error) {
	for _, id := range req.ClientIDs() {
		cli, ok := w.clients[id]
		if !ok {
			return nil, status.Errorf(codes.NotFound, "the client with ID %d was not found", id)
		}
		cli.Stop()
	}
	return &orchestrationpb.StopClientResponse{}, nil
}

func getConfiguration(conf map[uint32]*orchestrationpb.ReplicaInfo, client bool) ([]hotstuff.ReplicaInfo, error) {
	replicas := make([]hotstuff.ReplicaInfo, 0, len(conf))
	for _, replica := range conf {
		pubKey, err := keygen.ParsePublicKey(replica.GetPublicKey())
		if err != nil {
			return nil, err
		}
		var addr string
		if client {
			addr = net.JoinHostPort(replica.GetAddress(), strconv.Itoa(int(replica.GetClientPort())))
		} else {
			addr = net.JoinHostPort(replica.GetAddress(), strconv.Itoa(int(replica.GetReplicaPort())))
		}
		replicas = append(replicas, hotstuff.ReplicaInfo{
			ID:      hotstuff.ID(replica.GetID()),
			Address: addr,
			PubKey:  pubKey,
		})
	}
	return replicas, nil
}

// Defaults for PoLLiNg's probe interval P and report interval R when the
// options leave them zero (design: Measurement).
const (
	defaultPollingProbeInterval  = time.Second
	defaultPollingReportInterval = 5 * time.Second
)

// pollingReplica is what one replica's PoLLiNg prober and reporter need
// (design: Components 3-4). leaderrotation.New gets no sender or client
// ports, so the worker runs them beside the replica (design: Constraints).
// createReplica fills the first group of fields; start sets the rest.
type pollingReplica struct {
	sender         *network.GorumsSender            // its replica connections carry the pings
	signer         crypto.Base                      // signs reports with the replica's own key (R1.2)
	lm             latency.Matrix                   // emulated delays, for the return leg of each ping
	samples        *polling.Samples                 // written by the prober, read by the reporter
	probeInterval  time.Duration                    // P
	reportInterval time.Duration                    // R
	clientCreds    credentials.TransportCredentials // for the replicas' client ports
	logger         logging.Logger

	cancel       context.CancelFunc // stops the prober and reporter
	running      sync.WaitGroup     // counts the prober and reporter goroutines
	closeClients func()             // closes the reporter's client connections

	module   *leaderrotation.Polling // set by createReplica; its view counters
	reporter *polling.Reporter       // set by start; its report counters
}

// newPollingReplica applies the defaults P = 1 s and R = 5 s, keeps samples
// for 2R (so a crashed peer drops out of every report, E2 / R2.4), and picks
// the credentials for the client ports the way experiment clients do: TLS
// with the experiment's CA when TLS is on, otherwise insecure.
func newPollingReplica(opts *orchestrationpb.ReplicaOpts, sender *network.GorumsSender, base crypto.Base, logger logging.Logger) *pollingReplica {
	probe := opts.GetPollingProbeInterval().AsDuration() // nil-safe: a missing value reads as 0
	if probe <= 0 {
		probe = defaultPollingProbeInterval
	}
	report := opts.GetPollingReportInterval().AsDuration()
	if report <= 0 {
		report = defaultPollingReportInterval
	}
	creds := insecure.NewCredentials()
	if opts.GetUseTLS() {
		rootCAs := x509.NewCertPool()
		rootCAs.AppendCertsFromPEM(opts.GetCertificateAuthority())
		creds = credentials.NewClientTLSFromCert(rootCAs, "")
	}
	return &pollingReplica{
		sender:         sender,
		signer:         base,
		lm:             latency.MatrixFrom(opts.GetLocations()),
		samples:        polling.NewSamples(2 * report),
		probeInterval:  probe,
		reportInterval: report,
		clientCreds:    creds,
		logger:         logger,
	}
}

// start launches the prober and the reporter of replica self. It must run
// after replica.Connect: the prober reuses the sender's replica connections
// through a pollingpb view of them (as Kauri does with kauripb), so pings see
// the same delays as consensus messages. The reporter dials every replica's
// client port from conf, like an experiment client.
func (p *pollingReplica) start(self hotstuff.ID, conf map[uint32]*orchestrationpb.ReplicaInfo) error {
	nodes, err := pollingpb.ConfigurationFromRaw(p.sender.GorumsConfig(), nil)
	if err != nil {
		return err
	}
	clients, err := getConfiguration(conf, true)
	if err != nil {
		return err
	}
	submit, closeClients, err := polling.DialReplicaClients(clients, p.clientCreds)
	if err != nil {
		return err
	}
	prober := polling.NewProber(self, nodes, p.lm, p.samples, p.probeInterval, p.logger)
	reporter := polling.NewReporter(self, p.signer, p.samples, submit, p.reportInterval, p.logger)
	p.reporter = reporter
	// context.Context carries cancellation: cancel() makes both Run loops return.
	ctx, cancel := context.WithCancel(context.Background())
	p.cancel, p.closeClients = cancel, closeClients
	// Each Run blocks until ctx is cancelled, so each gets its own goroutine
	// (a lightweight thread); running.Go also counts it so stop can wait.
	p.running.Go(func() { prober.Run(ctx) })
	p.running.Go(func() { reporter.Run(ctx) })
	return nil
}

// stop ends the prober and reporter, waits for both to return, and closes the
// reporter's client connections. The worker calls it before replica.Stop,
// which closes the replica connections the pings use. It does nothing if
// start never ran.
func (p *pollingReplica) stop() {
	if p.cancel == nil {
		return
	}
	p.cancel()
	p.running.Wait()
	p.closeClients()
}

// logSummary logs one info-level line with replica self's PoLLiNg counters,
// so an experiment can report PoLLiNg's share of the views without debug
// logs (final review I4; format documented in the README):
//
//	polling: summary replica=1 views=120 polling=97 fallback=map[below-floor:9 startup:1] first-polling-view=14 since-first-polling=107 reports=6 report-failures=0
//
// views, polling, fallback (round-robin views by reason; Go prints a map's
// keys sorted), first-polling-view and since-first-polling come from
// leaderrotation.PollingStats; reports and report-failures from
// polling.ReporterStats. PoLLiNg's share after the warm-up is
// polling / since-first-polling. A counter whose source never ran is 0.
func (p *pollingReplica) logSummary(self hotstuff.ID) {
	var views leaderrotation.PollingStats // zero value: all counters 0
	if p.module != nil {
		views = p.module.Stats()
	}
	var reports polling.ReporterStats
	if p.reporter != nil {
		reports = p.reporter.Stats()
	}
	p.logger.Infof("polling: summary replica=%d views=%d polling=%d fallback=%v first-polling-view=%d since-first-polling=%d reports=%d report-failures=%d",
		self, views.Views, views.Polling, views.Fallback, views.FirstPollingView, views.SinceFirstPolling,
		reports.Submitted, reports.Failed)
}
