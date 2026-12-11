package server

import (
	"github.com/relab/gorums"
	"github.com/relab/hotstuff"
	"github.com/relab/hotstuff/internal/latency"
)

type serverOptions struct {
	id            hotstuff.ID
	latencyMatrix latency.Matrix
	gorumsSrvOpts []gorums.ServerOption
	polling       bool // register PoLLiNg's Ping service (see WithPolling)
}

// ServerOption is a function for configuring the Server.
type ServerOption func(*serverOptions)

// WithLatencies sets the locations assigned to the replicas and
// constructs the corresponding latency matrix.
func WithLatencies(id hotstuff.ID, locations []string) ServerOption {
	return func(opts *serverOptions) {
		opts.id = id
		opts.latencyMatrix = latency.MatrixFrom(locations)
	}
}

// WithPolling makes the server answer PoLLiNg's Ping RPC, so the other
// replicas can measure their round-trip time to this one (design: Measurement).
// Only replicas using the "polling" leader rotation need it.
func WithPolling() ServerOption {
	return func(opts *serverOptions) {
		opts.polling = true
	}
}

// WithGorumsServerOptions sets the gorums server options.
func WithGorumsServerOptions(opts ...gorums.ServerOption) ServerOption {
	return func(o *serverOptions) {
		o.gorumsSrvOpts = append(o.gorumsSrvOpts, opts...)
	}
}
