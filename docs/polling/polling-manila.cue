package config

// Local PoLLiNg demo: 4 replicas on this machine with emulated WAN latency.
// Durations in a config file are integers in nanoseconds (1000000000 = 1 s).
// A value set here overrides the matching command-line flag (e.g. duration
// overrides --duration); values not set here, such as the shared seed, come
// from the command line.
config: {
	replicaHosts: ["localhost"]
	clientHosts: ["localhost"]

	replicas: 4
	clients:  1

	// Experiment length: 30 s.
	duration: 30000000000

	// Replica 4 (Frankfurt) is the far one; PoLLiNg should keep it out of the candidate set.
	locations: ["Manila", "Singapore", "Tokyo", "Frankfurt"]

	leaderRotation: "polling"

	// PoLLiNg options, here at their default values (see README).
	pollingProbeInterval:  1000000000 // P = 1 s
	pollingReportInterval: 5000000000 // R = 5 s
	pollingMinReports:     0          // 0 = 2f+1
}
