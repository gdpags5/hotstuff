// polling_test.go checks how a CUE experiment file sets PoLLiNg's options
// (final review I5): the three keys are declared in schema.cue with their
// types and bounds, and the probe interval must stay below twice the report
// interval, because samples expire after 2R (design: Measurement).

package config_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/relab/hotstuff/internal/config"
)

// loadPolling writes a 4-replica polling config with the given extra CUE
// lines to a temporary file, loads it with config.Experiments and returns
// the single experiment or its error.
func loadPolling(t *testing.T, extra string) (*config.ExperimentConfig, error) {
	t.Helper()
	src := `package config

config: {
	replicaHosts: ["localhost"]
	clientHosts: ["localhost"]
	replicas: 4
	clients:  1
	leaderRotation: "polling"
` + extra + `
}
`
	path := filepath.Join(t.TempDir(), "polling.cue")
	if err := os.WriteFile(path, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	var (
		cfg *config.ExperimentConfig
		err error
	)
	for c, e := range config.Experiments(path, nil) {
		cfg, err = c, e
	}
	return cfg, err
}

// Durations are integers in nanoseconds; the three keys reach the
// ExperimentConfig fields, and leaving them out keeps the zero values (the
// worker and the module apply the defaults P = 1 s, R = 5 s, 2f+1).
func TestPollingOptionsFromCUE(t *testing.T) {
	cfg, err := loadPolling(t, `
	pollingMinReports:     2
	pollingProbeInterval:  500000000
	pollingReportInterval: 2000000000`)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.PollingMinReports != 2 || cfg.PollingProbeInterval != 500*time.Millisecond || cfg.PollingReportInterval != 2*time.Second {
		t.Errorf("got minReports=%d probe=%v report=%v, want 2, 500ms, 2s",
			cfg.PollingMinReports, cfg.PollingProbeInterval, cfg.PollingReportInterval)
	}

	cfg, err = loadPolling(t, "")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.PollingMinReports != 0 || cfg.PollingProbeInterval != 0 || cfg.PollingReportInterval != 0 {
		t.Errorf("unset keys gave minReports=%d probe=%v report=%v, want zero values",
			cfg.PollingMinReports, cfg.PollingProbeInterval, cfg.PollingReportInterval)
	}
}

// Values the schema or the loader must reject, each with the text the error
// must contain so the user can tell what is wrong.
func TestPollingOptionsRejected(t *testing.T) {
	for _, tt := range []struct {
		name, extra, wantErr string
	}{
		{"minReports equal to replicas", "pollingMinReports: 4", "pollingMinReports"},
		{"minReports above replicas", "pollingMinReports: 9", "pollingMinReports"},
		{"negative minReports", "pollingMinReports: -1", "pollingMinReports"},
		{"negative probe interval", "pollingProbeInterval: -1", "pollingProbeInterval"},
		{"negative report interval", "pollingReportInterval: -1", "pollingReportInterval"},
		{"duration as a string", `pollingProbeInterval: "500ms"`, "pollingProbeInterval"},
		{"probe interval equal to 2R", "pollingProbeInterval: 4000000000\n\tpollingReportInterval: 2000000000", "pollingProbeInterval"},
		{"probe interval at 2x the default R", "pollingProbeInterval: 10000000000", "pollingProbeInterval"},
		{"default probe interval at 2R", "pollingReportInterval: 500000000", "pollingProbeInterval"},
		{"misspelt key", "pollingMinReprots: 2", "pollingMinReprots"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := loadPolling(t, "\t"+tt.extra)
			if err == nil {
				t.Fatal("accepted")
			}
			t.Logf("error: %v", err)
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("error %q does not mention %s", err, tt.wantErr)
			}
		})
	}
}

// The README's example file loads, and its CUE values beat the command-line
// base: duration (nanoseconds in CUE) replaces --duration, while a value the
// file does not set, such as the shared seed, keeps the command-line value.
func TestPollingManilaExampleLoads(t *testing.T) {
	base := &config.ExperimentConfig{Duration: 10 * time.Second, SharedSeed: 7}
	var (
		cfg *config.ExperimentConfig
		err error
	)
	for c, e := range config.Experiments(filepath.Join("..", "..", "docs", "polling", "polling-manila.cue"), base) {
		cfg, err = c, e
	}
	if err != nil {
		t.Fatal(err)
	}
	if cfg.LeaderRotation != "polling" || cfg.Replicas != 4 || len(cfg.Locations) != 4 {
		t.Errorf("got leaderRotation=%q replicas=%d locations=%v", cfg.LeaderRotation, cfg.Replicas, cfg.Locations)
	}
	if cfg.Duration != 30*time.Second {
		t.Errorf("Duration = %v, want 30s from the file", cfg.Duration)
	}
	if cfg.SharedSeed != 7 {
		t.Errorf("SharedSeed = %d, want 7 from the command line", cfg.SharedSeed)
	}
	if cfg.PollingProbeInterval != time.Second || cfg.PollingReportInterval != 5*time.Second || cfg.PollingMinReports != 0 {
		t.Errorf("got probe=%v report=%v minReports=%d, want 1s, 5s, 0",
			cfg.PollingProbeInterval, cfg.PollingReportInterval, cfg.PollingMinReports)
	}
}
