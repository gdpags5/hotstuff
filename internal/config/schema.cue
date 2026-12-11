package config

import "list"

config: {
	// List of replica/client hosts (non-empty)
	replicaHosts: [_, ...string]
	clientHosts: [_, ...string]

	// Number of replicas/clients; must be greater than 0
	replicas: int & >0
	clients:  int & >0

	// `locations` must have exactly `replicas` entries.
	_exact: list.MinItems(replicas) & list.MaxItems(replicas)
	// `treePositions` must have exactly `replicas` entries and be unique.
	_exactAndUnique: _exact & list.UniqueItems()

	// List of integers representing positions in a tree (optional).
	// Root, left child, right child, left child of left child, etc.
	treePositions?: [...int & >=1 & <=replicas] & _exactAndUnique

	if treePositions == _|_ {
		// List of locations; optional when treePositions is not provided.
		locations?: [...string] & _exact
	}
	if treePositions != _|_ {
		// List of locations; required when treePositions is provided.
		locations!: [...string] & _exact
		// Branching factor of the tree; must be greater than 1 and at most half the number of replicas.
		branchFactor!: int & >1 & <=div(replicas, 2)
	}

	// Consensus algorithm to use. (Default: "chainedhotstuff")
	consensus: *"chainedhotstuff" | "simplehotstuff" | "fasthotstuff"
	// Leader rotation strategy to use. (Default: "round-robin")
	leaderRotation: *"round-robin" | "fixed" | "carousel" | "reputation" | "polling"
	// Cryptographic algorithm to use. (Default: "ecdsa")
	crypto: *"ecdsa" | "eddsa" | "bls12"
	// Communication protocol to use. (Default: "clique")
	communication: *"clique" | "kauri"

	// PoLLiNg options (optional; read only when leaderRotation is "polling").
	// Durations are integers in nanoseconds, as for every duration set in a
	// config file (e.g. 500000000 is 500 ms); 0 or absent selects the default.
	// The loader also checks that the probe interval, after defaults, is below
	// twice the report interval (samples expire after 2R).
	//
	// Probe interval P: how often every replica pings every other one. (Default: 1 s)
	pollingProbeInterval?: int & >=0
	// Report interval R: how often every replica submits its signed RTT report. (Default: 5 s)
	pollingReportInterval?: int & >=0
	// Reports needed about a replica before it can lead; below replicas. (Default: 0 = 2f+1)
	pollingMinReports?: int & >=0 & <replicas
	// Any other key starting with "polling" is a misspelling: reject it
	// instead of silently ignoring it.
	[=~"^polling" & !~"^polling(ProbeInterval|ReportInterval|MinReports)$"]: error("unknown PoLLiNg option; the keys are pollingProbeInterval, pollingReportInterval and pollingMinReports")

	// Byzantine strategy for different replicas (optional).
	byzantineStrategy?: {
		silentproposer?: [...int & >=1 & <=replicas]
		fork?: [...int & >=1 & <=replicas]
		increaseview?: [...int & >=1 & <=replicas]
	}
}
