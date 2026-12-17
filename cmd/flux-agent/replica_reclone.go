package main

import (
	"context"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/patroni"
)

// stuckReplicaAfter is how long a replica may stay out of streaming while its
// leader runs before it is cloned again: longer than a normal restart, catch-up
// or rewind, short enough that the cluster does not run a member short for long.
const stuckReplicaAfter = 15 * time.Minute

// stuckSinceFile holds when this member was first seen out of streaming.
const stuckSinceFile = "/tmp/flux-replica-stuck-since"

// replicaView is what decides whether a replica is stuck.
type replicaView struct {
	Role, State string // this member's, from its Patroni
	SystemID    string // this member's data
	LeaderUp    bool   // the leader's Patroni reports it running as primary
	LeaderSID   string // the leader's data
}

// replicaStuck reports whether this member is a replica of the leader's
// cluster that has not streamed since since (zero when it has), and returns
// the since to remember.
func replicaStuck(v replicaView, since, now time.Time) (bool, time.Time) {
	waiting := v.Role == "replica" && (v.State == "starting" || v.State == "in archive recovery" || v.State == "start failed")
	if !waiting || !v.LeaderUp || v.SystemID == "" || v.SystemID != v.LeaderSID {
		return false, time.Time{}
	}
	if since.IsZero() {
		return false, now
	}
	return now.Sub(since) >= stuckReplicaAfter, since
}

// reconcileStuckReplica clones this member again from the leader once it has
// been a replica out of streaming for stuckReplicaAfter while the leader of
// the same cluster runs: a replica whose WAL the leader no longer holds never
// catches up on its own.
func reconcileStuckReplica(cfg *config.Config) {
	pc := patroni.New(cfg.SSLEnabled, cfg.PatroniAPIPort)
	defer pc.Close()
	remote := patroni.New(cfg.SSLEnabled, cfg.HostPatroniAPIPort) // peers answer on the host port
	defer remote.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	v := replicaView{}
	if info, err := pc.GetInfo(ctx, "127.0.0.1"); err == nil {
		v.Role, v.State, v.SystemID = info.Role, info.State, info.DatabaseSystemIdentifier
	}
	if c, err := pc.Cluster(ctx, "127.0.0.1"); err == nil {
		for _, m := range c.Members {
			if (m.Role == "leader" || m.Role == "primary") && m.State == "running" {
				if info, err := remote.GetInfo(ctx, m.Host); err == nil &&
					(info.Role == "primary" || info.Role == "master") && info.State == "running" {
					v.LeaderUp, v.LeaderSID = true, info.DatabaseSystemIdentifier
				}
			}
		}
	}
	var since time.Time
	if b, err := os.ReadFile(stuckSinceFile); err == nil {
		if n, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64); err == nil {
			since = time.Unix(n, 0)
		}
	}
	stuck, since := replicaStuck(v, since, time.Now())
	if since.IsZero() {
		_ = os.Remove(stuckSinceFile)
	} else {
		_ = os.WriteFile(stuckSinceFile, []byte(strconv.FormatInt(since.Unix(), 10)), 0o644)
	}
	if !stuck {
		return
	}
	pkglog.Section("REPLICA RECLONE")
	pkglog.Warnf("replica %s has not streamed since %s while the leader runs; cloning it again from the leader",
		v.State, since.UTC().Format(time.RFC3339))
	if err := recloneFromLeader(cfg, v.LeaderSID); err != nil {
		pkglog.Errorf("clone again from the leader: %v", err)
		return
	}
	_ = os.Remove(stuckSinceFile)
}

// recloneFromLeader empties this member's volume, remembers the leader's
// identity for the empty member, and starts Patroni, which clones the leader.
func recloneFromLeader(cfg *config.Config, leaderSID string) error {
	if err := stopPatroni(); err != nil {
		return err
	}
	if err := dropOldData(postgresMount); err != nil {
		return err
	}
	resetDataDirCache()
	if err := saveReplacementIdentity(cfg, postgresMount, replacementIdentityFile, leaderSID, candidateIPs(cfg), nil); err != nil {
		return err
	}
	supervisorctl("start", "patroni")
	return nil
}
