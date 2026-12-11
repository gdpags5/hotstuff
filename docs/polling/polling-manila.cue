package config

// Local PoLLiNg demo: 4 replicas on this machine with emulated WAN latency.
// The experiment duration is not a CUE field (CUE has no time.Duration), so it
// comes from the command line: --duration 30s.
config: {
	replicaHosts: ["localhost"]
	clientHosts: ["localhost"]

	replicas: 4
	clients:  1

	// Replica 4 (Frankfurt) is the far one; PoLLiNg should keep it out of the candidate set.
	locations: ["Manila", "Singapore", "Tokyo", "Frankfurt"]

	leaderRotation: "polling"
}
