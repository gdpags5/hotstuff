package orchestration_test

import (
	"io"
	"math"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/relab/hotstuff"
	"github.com/relab/hotstuff/core/logging"
	"github.com/relab/hotstuff/internal/config"
	"github.com/relab/hotstuff/internal/orchestration"
	"github.com/relab/hotstuff/internal/protostream"
	"github.com/relab/hotstuff/internal/test"
	"github.com/relab/hotstuff/internal/tree"
	"github.com/relab/hotstuff/metrics"
	"github.com/relab/hotstuff/protocol/comm"
	"github.com/relab/hotstuff/protocol/leaderrotation"
	"github.com/relab/hotstuff/protocol/rules"
	"github.com/relab/hotstuff/security/crypto"
	"github.com/relab/iago/iagotest"
)

func makeCfg(
	replicas, clients int,
	consensusImpl, crypto, leaderRotation string,
	byzantine map[string][]uint32,
	branchFactor uint32,
	randomTree bool,
	commName string,
) *config.ExperimentConfig {
	useAggQC := consensusImpl == rules.NameFastHotStuff
	cfg := &config.ExperimentConfig{
		Replicas:          replicas,
		Clients:           clients,
		TreePositions:     tree.DefaultTreePosUint32(replicas),
		RandomTree:        randomTree,
		BranchFactor:      branchFactor,
		Consensus:         consensusImpl,
		Communication:     commName,
		Crypto:            crypto,
		LeaderRotation:    leaderRotation,
		ByzantineStrategy: byzantine,
		UseAggQC:          useAggQC,

		// Common default values:
		ReplicaHosts:      []string{"localhost"},
		ClientHosts:       []string{"localhost"},
		Duration:          5 * time.Second,
		BatchSize:         100,
		ConnectTimeout:    time.Second,
		ViewTimeout:       100 * time.Millisecond,
		DurationSamples:   1000,
		TimeoutMultiplier: 1.2,
		MaxConcurrent:     250,
		PayloadSize:       100,
		RateLimit:         math.Inf(1),
		ClientTimeout:     500 * time.Millisecond,
		TreeDelta:         30 * time.Millisecond,
	}
	if randomTree {
		tree.Shuffle(cfg.TreePositions)
	}
	return cfg
}

// run runs the experiment with an in-process controller and worker. It
// returns the worker so a test can inspect it after the run; tests that do
// not need it ignore the result.
func run(t *testing.T, cfg *config.ExperimentConfig) *orchestration.Worker {
	t.Helper()

	controllerStream, workerStream := net.Pipe()
	workerProxy := orchestration.NewRemoteWorker(protostream.NewWriter(controllerStream), protostream.NewReader(controllerStream))
	worker := orchestration.NewWorker(protostream.NewWriter(workerStream), protostream.NewReader(workerStream), metrics.NopLogger(), nil, 0)

	experiment, err := orchestration.NewExperiment(
		cfg,
		map[string]orchestration.RemoteWorker{"localhost": workerProxy},
		logging.New("ctrl"),
	)
	if err != nil {
		t.Fatal(err)
	}

	c := make(chan error)
	go func() {
		c <- worker.Run()
	}()

	if err = experiment.Run(); err != nil {
		t.Fatal(err)
	}
	if err = <-c; err != nil {
		t.Fatal(err)
	}
	return &worker
}

func TestOrchestration(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping slow test in short mode")
	}
	fork := map[string][]uint32{"fork": {1}}
	silentProposer := map[string][]uint32{"silentproposer": {1}}

	tests := []struct {
		consensus    string
		crypto       string
		byzantine    map[string][]uint32
		commName     string
		replicas     int
		branchFactor uint32
		randomTree   bool
	}{
		{consensus: rules.NameChainedHotStuff, crypto: crypto.NameECDSA, replicas: 4},
		{consensus: rules.NameChainedHotStuff, crypto: crypto.NameEDDSA, replicas: 4},
		{consensus: rules.NameChainedHotStuff, crypto: crypto.NameBLS12, replicas: 4},
		{consensus: rules.NameFastHotStuff, crypto: crypto.NameECDSA, replicas: 4},
		{consensus: rules.NameFastHotStuff, crypto: crypto.NameEDDSA, replicas: 4},
		{consensus: rules.NameFastHotStuff, crypto: crypto.NameBLS12, replicas: 4},
		{consensus: rules.NameSimpleHotStuff, crypto: crypto.NameECDSA, replicas: 4},
		{consensus: rules.NameSimpleHotStuff, crypto: crypto.NameEDDSA, replicas: 4},
		{consensus: rules.NameSimpleHotStuff, crypto: crypto.NameBLS12, replicas: 4},
		{consensus: rules.NameChainedHotStuff, crypto: crypto.NameECDSA, byzantine: fork, replicas: 4},
		{consensus: rules.NameChainedHotStuff, crypto: crypto.NameECDSA, byzantine: silentProposer, replicas: 4},
		{consensus: rules.NameChainedHotStuff, crypto: crypto.NameECDSA, commName: comm.NameKauri, replicas: 7, branchFactor: 2},
		{consensus: rules.NameChainedHotStuff, crypto: crypto.NameBLS12, commName: comm.NameKauri, replicas: 7, branchFactor: 2},
		{consensus: rules.NameChainedHotStuff, crypto: crypto.NameECDSA, commName: comm.NameKauri, replicas: 7, branchFactor: 2, randomTree: true},
		{consensus: rules.NameChainedHotStuff, crypto: crypto.NameBLS12, commName: comm.NameKauri, replicas: 7, branchFactor: 2, randomTree: true},
	}

	for _, tt := range tests {
		t.Run(test.Name("consensus", tt.consensus, "crypto", tt.crypto, "byzantine", tt.byzantine, "kauri", tt.commName), func(t *testing.T) {
			var leaderRotation string
			if tt.commName != "" {
				leaderRotation = leaderrotation.NameTree
			} else {
				tt.commName = comm.NameClique
				leaderRotation = leaderrotation.NameRoundRobin
			}
			cfg := makeCfg(
				tt.replicas, 2,
				tt.consensus,
				tt.crypto,
				leaderRotation,
				tt.byzantine,
				tt.branchFactor,
				tt.randomTree,
				tt.commName,
			)
			run(t, cfg)
		})
	}
}

// TestPolling runs PoLLiNg leader rotation end to end on four replicas with
// emulated locations (design: Testing, Integration and Steady-state check):
// replicas probe each other, submit signed RTT reports as client commands,
// and pick leaders from the committed reports.
//
// Matching command hashes alone would also pass a run that commits nothing,
// so the test reads the replicas' debug logs (see captureReplicaLogs):
//   - both cases must commit blocks ("EXEC" lines); with silentproposer this
//     shows the run keeps committing with one Byzantine replica (E2 / R2.4);
//   - both cases must log one summary line per replica, each with at least
//     one submitted report (see checkSummaries);
//   - the fault-free case must take the PoLLiNg path at least once, and no
//     candidate set or PoLLiNg-chosen leader may be replica 4 (Frankfurt),
//     whose median RTT (221.6 ms) is above the threshold 75.3 / 0.7 = 107.6 ms;
//   - in the fault-free case PoLLiNg must choose the leader of at least half
//     of the views from its first PoLLiNg view on (design: Testing,
//     Steady-state check, "most views"), on every replica;
//   - Manila, Singapore and Tokyo must each hold a fresh RTT sample for
//     Frankfurt, so Frankfurt is excluded by the threshold, not because no
//     one could measure it.
func TestPolling(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping slow test in short mode")
	}
	tests := []struct {
		byzantine map[string][]uint32
	}{
		{byzantine: nil},
		{byzantine: map[string][]uint32{"silentproposer": {1}}},
	}
	for _, tt := range tests {
		t.Run(test.Name("byzantine", tt.byzantine), func(t *testing.T) {
			cfg := makeCfg(4, 2, rules.NameChainedHotStuff, crypto.NameECDSA, leaderrotation.NamePolling, tt.byzantine, 0, false, comm.NameClique)
			cfg.Locations = []string{"Manila", "Singapore", "Tokyo", "Frankfurt"}
			// A ping times out after P. The timeout covers the request leg
			// (up to about 128 ms to or from Frankfurt) plus any wait behind
			// consensus messages on the same stream; P = 500 ms leaves room
			// for both, so Frankfurt is measured (checked below) on top of
			// the largest round trip, Manila-Frankfurt at about 255 ms.
			// R = 1 s (instead of 5 s) commits several reports in the 5 s run.
			cfg.PollingProbeInterval = 500 * time.Millisecond
			cfg.PollingReportInterval = time.Second

			logs := captureReplicaLogs(t)
			worker := run(t, cfg)
			out := logs()

			n := strings.Count(out, "EXEC: ") // one line per block committed, summed over the replicas
			if n == 0 {
				t.Fatal("no block was committed")
			}
			t.Logf("%d blocks committed (summed over the replicas)", n)
			checkSummaries(t, out, tt.byzantine == nil)
			if tt.byzantine != nil {
				return
			}
			checkPollingPath(t, out)
			for id := hotstuff.ID(1); id <= 3; id++ {
				found := false
				for _, e := range worker.PollingSnapshot(id) {
					if e.Target == 4 {
						found = true
						t.Logf("replica %d measured Frankfurt at %v", id, e.RTT)
					}
				}
				if !found {
					t.Errorf("replica %d has no fresh RTT sample for Frankfurt (4)", id)
				}
			}
		})
	}
}

// pollingLine matches the polling module's steady-state log line
// "polling: view=V candidates=[a b c] leader=L" (protocol/leaderrotation/polling.go).
var pollingLine = regexp.MustCompile(`polling: view=\d+ candidates=\[([0-9 ]*)\] leader=(\d+)`)

// summaryLine matches the worker's per-replica summary, logged at info level
// when a replica stops (pollingReplica.logSummary in worker.go, documented in
// the README). Groups: 1 replica, 2 views, 3 polling, 4 first-polling-view,
// 5 since-first-polling, 6 reports, 7 report-failures.
var summaryLine = regexp.MustCompile(`polling: summary replica=(\d+) views=(\d+) polling=(\d+) fallback=map\[[^\]]*\] first-polling-view=(\d+) since-first-polling=(\d+) reports=(\d+) report-failures=(\d+)`)

// checkSummaries asserts one summary line per replica, each with at least one
// submitted report. With wantShare (the fault-free case) it also asserts that
// PoLLiNg chose the leader of at least half of the views counted from the
// first PoLLiNg view on, i.e. after the warm-up in which no report has been
// committed yet.
func checkSummaries(t *testing.T, out string, wantShare bool) {
	t.Helper()
	matches := summaryLine.FindAllStringSubmatch(out, -1)
	if len(matches) != 4 {
		t.Fatalf("found %d summary lines, want 4 (one per replica)", len(matches))
	}
	for _, m := range matches {
		t.Log(m[0])
		num := func(i int) int {
			v, err := strconv.Atoi(m[i])
			if err != nil {
				t.Fatal(err)
			}
			return v
		}
		if num(6) == 0 {
			t.Errorf("replica %s submitted no reports", m[1])
		}
		if !wantShare {
			continue
		}
		polling, since := num(3), num(5)
		if since == 0 {
			t.Errorf("replica %s never took the PoLLiNg path", m[1])
		} else if 2*polling < since {
			t.Errorf("replica %s: PoLLiNg chose %d of the %d views after its first PoLLiNg view, below half", m[1], polling, since)
		}
	}
}

// checkPollingPath asserts that the PoLLiNg path was taken at least once and
// that Frankfurt (replica 4) never appears as a candidate or chosen leader.
func checkPollingPath(t *testing.T, out string) {
	t.Helper()
	matches := pollingLine.FindAllStringSubmatch(out, -1)
	if len(matches) == 0 {
		t.Fatal("the PoLLiNg path was never taken (every view fell back to round-robin)")
	}
	for _, m := range matches {
		if slices.Contains(strings.Fields(m[1]), "4") {
			t.Fatalf("Frankfurt (4) is a candidate: %s", m[0])
		}
		if !slices.Contains([]string{"1", "2", "3"}, m[2]) {
			t.Fatalf("PoLLiNg chose leader %s, want 1, 2 or 3: %s", m[2], m[0])
		}
	}
	t.Logf("PoLLiNg path taken in %d leader selections", len(matches))
}

// captureReplicaLogs redirects the logs of every replica created afterwards
// into a temporary file and returns a function that restores stderr and
// returns what was logged. The replicas run in-process, and core/logging.New
// writes to os.Stderr as it is when the logger is built, so replacing
// os.Stderr before run is enough. The polling module ("leaderrotation") and
// the committer ("consensus") log the checked lines at debug level, so only
// those packages are raised to debug; cleanup puts them back to info (the
// default) and restores os.Stderr even if the test fails.
func captureReplicaLogs(t *testing.T) func() string {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "replicas-*.log")
	if err != nil {
		t.Fatal(err)
	}
	orig := os.Stderr
	os.Stderr = f
	logging.SetPackageLogLevel("leaderrotation", "debug")
	logging.SetPackageLogLevel("consensus", "debug")
	restore := func() {
		os.Stderr = orig
		logging.SetPackageLogLevel("leaderrotation", "info")
		logging.SetPackageLogLevel("consensus", "info")
		_ = f.Close()
	}
	t.Cleanup(restore)
	return func() string {
		restore()
		b, err := os.ReadFile(f.Name())
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
}

func TestDeployment(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping slow test in short mode")
	}
	if os.Getenv("GITHUB_ACTIONS") != "" && runtime.GOOS != "linux" {
		t.Skip("GitHub Actions only supports linux containers on linux runners.")
	}
	if os.Getenv("ACT") != "" {
		t.Skip("Skipping docker-in-docker test when running with act")
	}

	numReplicas := 4
	numClients := 2
	numHosts := numReplicas + numClients
	exe := compileBinary(t)
	g := iagotest.CreateSSHGroup(t, numHosts, true)

	sessions, err := orchestration.Deploy(g, orchestration.DeployConfig{
		ExePath:  exe,
		LogLevel: "info",
	})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	wg.Add(len(sessions))
	workers := make(map[string]orchestration.RemoteWorker)
	allHosts := make([]string, 0, numHosts)
	for host, session := range sessions {
		t.Logf("Added worker host: %s", host)
		allHosts = append(allHosts, host)
		workers[host] = orchestration.NewRemoteWorker(protostream.NewWriter(session.Stdin()), protostream.NewReader(session.Stdout()))
		go func(session orchestration.WorkerSession) {
			_, err := io.Copy(os.Stderr, session.Stderr())
			if err != nil {
				t.Error("failed to copy stderr:", err)
			}
			wg.Done()
		}(session)
	}

	// Add all replica and client hostnames (that came from workers) separately
	// to the config.
	cfg := &config.ExperimentConfig{
		Replicas:          numReplicas,
		Clients:           numClients,
		ReplicaHosts:      allHosts[:numReplicas],
		ClientHosts:       allHosts[numReplicas : numReplicas+numClients],
		Duration:          10 * time.Second,
		ClientTimeout:     500 * time.Millisecond,
		ConnectTimeout:    time.Second,
		MaxConcurrent:     250,
		PayloadSize:       100,
		RateLimit:         math.Inf(1),
		BatchSize:         100,
		ViewTimeout:       100 * time.Millisecond,
		DurationSamples:   1000,
		TimeoutMultiplier: 1.2,
		Consensus:         rules.NameChainedHotStuff,
		Crypto:            crypto.NameECDSA,
		LeaderRotation:    leaderrotation.NameRoundRobin,
		Communication:     comm.NameClique,
	}

	experiment, err := orchestration.NewExperiment(
		cfg,
		workers,
		logging.New("ctrl"),
	)
	if err != nil {
		t.Fatal(err)
	}

	if err = experiment.Run(); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
}

func findProjectRoot(t *testing.T) string {
	// The path to the parent folder of this file.
	// Will need to be updated if the package is ever moved.
	packagePath := filepath.Join("internal", "orchestration")

	_, curFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("failed to get caller info")
	}

	base := filepath.Dir(curFile)
	if !strings.HasSuffix(base, packagePath) {
		t.Fatalf("expected the current file to be within '%s'", packagePath)
	}

	root, err := filepath.Abs(strings.TrimSuffix(base, packagePath))
	if err != nil {
		t.Fatal("failed to get absolute path of project root: ", err)
	}

	return root
}

// compileBinary compiles the hotstuff binary for deployment testing on Linux containers.
func compileBinary(t *testing.T) string {
	dir := t.TempDir()
	exe := filepath.Join(dir, "hotstuff")
	cmd := exec.Command("go", "build", "-o", exe, "./cmd/hotstuff")
	cmd.Dir = findProjectRoot(t)
	// assume docker host is using the same architecture
	// CGO_ENABLED=0 ensures a static binary that works on Alpine Linux (musl)
	cmd.Env = append(os.Environ(), "GOOS=linux", "GOARCH="+runtime.GOARCH, "CGO_ENABLED=0")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Logf("%s", out)
		t.Fatal(err)
	}
	return exe
}
