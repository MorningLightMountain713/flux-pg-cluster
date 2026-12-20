package main

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/patroni"
)

// stuckReplicaAfter is how long a replica may replay nothing while behind its
// running leader before it is cloned again: longer than a normal restart, catch-up
// or rewind, short enough that the cluster does not run a member short for long.
const stuckReplicaAfter = 15 * time.Minute

// stuckSinceFile holds when this member was first seen replaying nothing, and
// its replay position then.
const stuckSinceFile = "/tmp/flux-replica-stuck-since"

// replicaView is what decides whether a replica is stuck.
type replicaView struct {
	Role             string // this member's, from its Patroni
	ReplicationState string // its WAL receiver's state, "" when it has none
	SystemID         string // this member's data
	LeaderUp         bool   // the leader's Patroni reports it running as primary
	LeaderSID        string // the leader's data
	Replay           uint64 // this member's replayed WAL position, when ReplayKnown
	ReplayKnown      bool
	LeaderLSN        uint64 // the leader's WAL position, when LeaderLSNKnown
	LeaderLSNKnown   bool
}

// stuckState is when this member was first seen stuck, and its replay
// position then.
type stuckState struct {
	Since  time.Time
	Replay uint64
}

func formatStuckState(st stuckState) string {
	return fmt.Sprintf("%d %d\n", st.Since.Unix(), st.Replay)
}

// parseStuckState reads formatStuckState's line; a file holding only the
// time, as an earlier agent wrote it, reads with replay position 0.
func parseStuckState(s string) stuckState {
	f := strings.Fields(s)
	var st stuckState
	if len(f) > 0 {
		if n, err := strconv.ParseInt(f[0], 10, 64); err == nil {
			st.Since = time.Unix(n, 0)
		}
	}
	if len(f) > 1 {
		st.Replay, _ = strconv.ParseUint(f[1], 10, 64)
	}
	return st
}

// replicaStuck reports whether this member is a replica of the running
// leader's cluster that has replayed nothing for stuckReplicaAfter while
// behind the leader, and returns the state to remember. Replay, not the WAL
// receiver's state, is the measure: a receiver can reconnect and stream over
// and over while replay never moves (WAL from a timeline the leader does not
// have), and a replica that has replayed all the leader holds waits for
// nothing.
func replicaStuck(v replicaView, st stuckState, now time.Time) (bool, stuckState) {
	if v.Role != "replica" || !v.LeaderUp || v.SystemID == "" || v.SystemID != v.LeaderSID {
		return false, stuckState{}
	}
	if v.ReplayKnown && v.LeaderLSNKnown && v.Replay >= v.LeaderLSN {
		return false, stuckState{}
	}
	if st.Since.IsZero() || v.ReplayKnown && v.Replay > st.Replay {
		return false, stuckState{Since: now, Replay: v.Replay}
	}
	return now.Sub(st.Since) >= stuckReplicaAfter, st
}

// reconcileStuckReplica asks Patroni to clone this member again from the
// leader once replicaStuck says so: a replica whose WAL the leader no longer
// holds, or that sits on a timeline the leader does not have, never catches
// up, and Patroni re-clones on its own only after a failed rewind or a
// diverged timeline it can see.
func reconcileStuckReplica(cfg *config.Config) {
	pc := patroni.New(cfg.SSLEnabled, cfg.PatroniAPIPort)
	defer pc.Close()
	remote := patroni.New(cfg.SSLEnabled, cfg.HostPatroniAPIPort) // peers answer on the host port
	defer remote.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	v := replicaView{}
	if info, err := pc.GetInfo(ctx, "127.0.0.1"); err == nil {
		v.Role, v.ReplicationState, v.SystemID = info.Role, info.ReplicationState, info.DatabaseSystemIdentifier
		if p := info.Xlog.ReplayedLocation; p != nil {
			v.Replay, v.ReplayKnown = *p, true
		}
	}
	if c, err := pc.Cluster(ctx, "127.0.0.1"); err == nil {
		for _, m := range c.Members {
			if (m.Role == "leader" || m.Role == "primary") && m.State == "running" {
				if info, err := remote.GetInfo(ctx, m.Host); err == nil &&
					(info.Role == "primary" || info.Role == "master") && info.State == "running" {
					v.LeaderUp, v.LeaderSID = true, info.DatabaseSystemIdentifier
					if p := info.Xlog.Location; p != nil {
						v.LeaderLSN, v.LeaderLSNKnown = *p, true
					}
				}
			}
		}
	}
	var prev stuckState
	if b, err := os.ReadFile(stuckSinceFile); err == nil {
		prev = parseStuckState(string(b))
	}
	stuck, st := replicaStuck(v, prev, time.Now())
	if st.Since.IsZero() {
		_ = os.Remove(stuckSinceFile)
	} else {
		_ = os.WriteFile(stuckSinceFile, []byte(formatStuckState(st)), 0o644)
	}
	if !stuck {
		return
	}
	pkglog.Section("REPLICA RECLONE")
	pkglog.Warnf("replica has replayed nothing since %s while behind the running leader; asking Patroni to clone it again from the leader",
		st.Since.UTC().Format(time.RFC3339))
	if err := pc.Reinitialize(ctx, "127.0.0.1"); err != nil {
		pkglog.Errorf("reinitialize: %v", err)
		return
	}
	_ = os.Remove(stuckSinceFile)
}
