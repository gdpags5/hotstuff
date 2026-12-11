// export_test.go gives the package's external tests (package
// orchestration_test) read access to PoLLiNg state. Files ending in _test.go
// are compiled only by "go test", so this is not part of the hotstuff binary.

package orchestration

import (
	"time"

	"github.com/relab/hotstuff"
	"github.com/relab/hotstuff/protocol/leaderrotation"
)

// PollingSnapshot returns replica id's current RTT snapshot (median RTT per
// peer with a fresh sample), or nil if the replica does not use PoLLiNg.
// Call it only after the worker has stopped, so nothing else touches w.
func (w *Worker) PollingSnapshot(id hotstuff.ID) []leaderrotation.TargetRTT {
	pr, ok := w.polling[id]
	if !ok {
		return nil
	}
	return pr.samples.Snapshot(time.Now())
}
