package main

import "github.com/RunOnFlux/flux-pg-cluster/internal/config"

// maxEtcdElectionTimeoutMS is the longest election timeout etcd accepts.
const maxEtcdElectionTimeoutMS = 50000

// etcdTimers are the raft timers etcd runs with. Values etcd would refuse (not
// positive, an election timeout under five heartbeats or over 50 s) fall back
// to the defaults rather than stop etcd from starting.
func etcdTimers(heartbeatMS, electionMS int) (heartbeat, election int) {
	if heartbeatMS <= 0 || electionMS < 5*heartbeatMS || electionMS > maxEtcdElectionTimeoutMS {
		return config.DefaultEtcdHeartbeatIntervalMS, config.DefaultEtcdElectionTimeoutMS
	}
	return heartbeatMS, electionMS
}
