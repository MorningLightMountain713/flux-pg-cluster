package main

import (
	"fmt"
	"slices"
	"sort"
)

// A major upgrade runs as a sequence of steps recorded in etcd. The leader
// writes each step with quorum before taking it, so a member that restarts
// mid-upgrade reads where the cluster is.
type upgradeStep string

const (
	// stepStopping: the leader pauses Patroni's automatic failover; once every
	// replica's Patroni reports the pause, the leader shuts PostgreSQL down
	// cleanly and records its shutdown checkpoint as StopLSN. Each replica
	// stops once it has replayed StopLSN, so every replica holds every write
	// the leader acknowledged. Then the leader links the new major.
	stepStopping upgradeStep = "stopping"
	// stepUpgrading: the leader's pg_upgrade --link has begun. From here the
	// old data on the leader is no longer safe to start.
	stepUpgrading upgradeStep = "upgrading"
	// stepStarting: the leader starts Patroni on the new major, under the new
	// system identifier, and checks it takes writes.
	stepStarting upgradeStep = "starting"
	// stepRecloning: each replica drops its old data and clones the new
	// primary; the kept replica goes last, so until then one copy of the old
	// data survives to back the upgrade out.
	stepRecloning upgradeStep = "recloning"
	stepDone      upgradeStep = "done"
	// stepAborted: the upgrade stopped before the leader linked its data;
	// every member starts Patroni on the old major again.
	stepAborted upgradeStep = "aborted"
	// stepFailed: the upgrade stopped after the leader began linking. Nothing
	// is started automatically and failover stays paused; the kept replica
	// holds the old data with every acknowledged write.
	stepFailed upgradeStep = "failed"
)

// upgradeRecord is the upgrade's state in etcd.
type upgradeRecord struct {
	From         string        `json:"from"`
	To           string        `json:"to"`
	FromSystemID string        `json:"from_system_id"`
	ToSystemID   string        `json:"to_system_id,omitempty"`
	Leader       string        `json:"leader"`
	StopLSN      string        `json:"stop_lsn,omitempty"` // the leader's clean shutdown checkpoint
	Keep         string        `json:"keep"`
	Step         upgradeStep   `json:"step"`
	Error        string        `json:"error,omitempty"`
	Locale       clusterLocale `json:"locale"`
	Updated      int64         `json:"updated"` // unix seconds of the last step
}

// abortedRetryAfter is how long an aborted upgrade waits before the leader
// tries it again, each attempt taking a fresh dump.
const abortedRetryAfter = 6 * 60 * 60

// stopTimeout is how long the leader waits, from recording StopLSN, for every
// replica to replay it and stop before it aborts the upgrade.
const stopTimeout = 10 * 60

// ackBehind is a replica's acknowledgement that it can never replay StopLSN:
// its PostgreSQL is not running (its Patroni is held for the step) and its
// last restartpoint is short of StopLSN, so the leader aborts at once.
const ackBehind = "behind"

// memberAdvert is what each member's daemon publishes about its image and data.
type memberAdvert struct {
	Version   string   `json:"version"`
	Majors    []string `json:"majors"`
	DataMajor string   `json:"data_major"`
	// Target is the major this member's spec asks to upgrade to; empty when
	// it asks for none.
	Target string `json:"target,omitempty"`
	// RESTClientCert: this member presents its certificate to Patroni's REST
	// API, so the others may require one for the write endpoints.
	RESTClientCert bool `json:"rest_client_cert,omitempty"`
	// PGClientCert: this member shows its certificate to the other members'
	// PostgreSQL.
	PGClientCert bool `json:"pg_client_cert,omitempty"`
	// LayoutConvert: this member converts a root-layout cluster in place
	// (layout_convert.go); RootLayout: its data is still at the root.
	LayoutConvert bool `json:"layout_convert,omitempty"`
	RootLayout    bool `json:"root_layout,omitempty"`
	// Links is this member's round trip to each other member, in ms.
	Links map[string]int `json:"links,omitempty"`
	// ClusterSettings is what this member's spec sets for the whole cluster.
	ClusterSettings string `json:"cluster_settings,omitempty"`
}

// upgradeView is one member's observation of the cluster for one cycle.
type upgradeView struct {
	Me       string // this member's name
	Plan     postgresMajorPlan
	Primary  bool     // this member is Patroni's running primary
	Healthy  bool     // every member runs and every replica streams
	Members  []string // the etcd voting members, this one included
	Adverts  map[string]memberAdvert
	Acks     map[string]string // member -> the step it last completed
	Record   *upgradeRecord
	LocalSID string // this member's PostgreSQL system identifier, if it has data
	// DCSPaused: Patroni's cluster-wide pause is set in the DCS.
	DCSPaused bool
	// FailoverHeld: this member cannot take over: its Patroni reports the
	// pause, is not running, or is held back by patroni-start.
	FailoverHeld bool
	// StandbyCluster: the cluster follows another (a move); it upgrades after.
	StandbyCluster bool
	Now            int64 // unix seconds
}

type upgradeAction string

const (
	actNone        upgradeAction = ""
	actBegin       upgradeAction = "begin"        // leader: record the upgrade, move to stopping
	actPause       upgradeAction = "pause"        // leader: pause Patroni's failover in the DCS
	actAckPaused   upgradeAction = "ack-paused"   // replica: ack "paused"
	actSeal        upgradeAction = "seal"         // leader: shut PostgreSQL down cleanly, record StopLSN
	actStopSelf    upgradeAction = "stop-self"    // replica: replay StopLSN, stop, ack "stopped"
	actAbort       upgradeAction = "abort"        // leader: replicas did not stop in time
	actUpgrade     upgradeAction = "upgrade"      // leader: stop Patroni, link the new major
	actStartNew    upgradeAction = "start-new"    // leader: start Patroni on the new major
	actRecloneSelf upgradeAction = "reclone-self" // replica: drop old data, clone the new primary
	actFinish      upgradeAction = "finish"       // leader: every replica recloned
	actStartOld    upgradeAction = "start-old"    // aborted: start Patroni on the old major
)

// decideUpgrade is the one thing this member does next for a major upgrade,
// and why when it waits.
func decideUpgrade(v upgradeView) (upgradeAction, string) {
	r := v.Record
	if r != nil && r.Step == stepAborted && allAcked(v.Members, v.Acks, "aborted") && v.Now-r.Updated > abortedRetryAfter {
		r = nil // retry
	}
	if r == nil || r.Step == stepDone {
		if v.Plan.UpgradeTo == "" {
			return actNone, ""
		}
		if r != nil && r.To == v.Plan.UpgradeTo {
			return actNone, "" // done, and the data runs the target on the next start
		}
		if !v.Primary {
			return actNone, "the primary begins the upgrade"
		}
		if why := upgradeBlocked(v); why != "" {
			return actNone, why
		}
		return actBegin, ""
	}
	leader := v.Me == r.Leader
	switch r.Step {
	case stepStopping:
		if !leader {
			switch {
			case v.Acks[v.Me] == "stopped":
				return actNone, "waiting for the leader to upgrade"
			case r.StopLSN != "":
				return actStopSelf, ""
			case v.Acks[v.Me] == "paused":
				return actNone, "waiting for the leader to shut down"
			case v.FailoverHeld:
				return actAckPaused, ""
			}
			return actNone, "waiting for Patroni to report the pause"
		}
		if r.StopLSN == "" {
			if !v.DCSPaused {
				return actPause, ""
			}
			for _, m := range v.Members {
				if m != r.Leader && v.Acks[m] != "paused" && v.Acks[m] != "stopped" {
					return actNone, fmt.Sprintf("waiting for %s to report the pause", m)
				}
			}
			return actSeal, ""
		}
		for _, m := range v.Members {
			if m != r.Leader && v.Acks[m] == ackBehind {
				return actAbort, ""
			}
		}
		for _, m := range v.Members {
			if m != r.Leader && v.Acks[m] != "stopped" {
				if v.Now-r.Updated > stopTimeout {
					return actAbort, ""
				}
				return actNone, fmt.Sprintf("waiting for %s to replay %s and stop", m, r.StopLSN)
			}
		}
		return actUpgrade, ""
	case stepUpgrading:
		if leader {
			return actUpgrade, "" // resumes or records the failure
		}
		return actNone, "waiting for the leader to upgrade"
	case stepStarting:
		if leader {
			return actStartNew, ""
		}
		return actNone, "waiting for the leader to start the new major"
	case stepRecloning:
		if leader {
			for _, m := range v.Members {
				if m != r.Leader && v.Acks[m] != "recloned" {
					return actNone, fmt.Sprintf("waiting for %s to reclone", m)
				}
			}
			return actFinish, ""
		}
		if v.Acks[v.Me] == "recloned" {
			return actNone, ""
		}
		if v.Me == r.Keep {
			for _, m := range v.Members {
				if m != r.Leader && m != r.Keep && v.Acks[m] != "recloned" {
					return actNone, fmt.Sprintf("keeping the old data until %s has recloned", m)
				}
			}
		}
		return actRecloneSelf, ""
	case stepAborted:
		if v.Acks[v.Me] != "aborted" {
			return actStartOld, ""
		}
		return actNone, ""
	case stepFailed:
		return actNone, "the upgrade failed after the leader began linking: " + r.Error
	}
	return actNone, fmt.Sprintf("unknown upgrade step %q", r.Step)
}

func allAcked(members []string, acks map[string]string, step string) bool {
	for _, m := range members {
		if acks[m] != step {
			return false
		}
	}
	return true
}

// upgradeActive reports a record that the rest of the daemon must stand aside for.
func upgradeActive(r *upgradeRecord) bool {
	return r != nil && r.Step != stepDone && r.Step != stepAborted
}

// patroniMayStart says whether this member's Patroni may run while r is the
// upgrade record: no member's while replicas stop and the leader links, or
// after the link failed; only the leader's while it starts the new major; and
// any member's from then on.
func patroniMayStart(r *upgradeRecord, me string) bool {
	if r == nil {
		return true
	}
	switch r.Step {
	case stepStopping, stepUpgrading, stepFailed:
		return false
	case stepStarting:
		return me == r.Leader
	}
	return true
}

// upgradeBlocked says why the leader may not begin an upgrade yet.
func upgradeBlocked(v upgradeView) string {
	if v.StandbyCluster {
		return "the cluster follows another in a move; it upgrades once it runs on its own"
	}
	if clusterSizeProblem(len(v.Members)) != "" || len(v.Members) < 2 {
		// A single member has no replica to keep the old data; it upgrades only
		// by dump and restore.
		return "an in-place upgrade needs a replica to keep the old data"
	}
	if !v.Healthy {
		return "waiting for every member to run and every replica to stream"
	}
	for _, m := range v.Members {
		a, ok := v.Adverts[m]
		if !ok {
			return fmt.Sprintf("%s has not advertised its image", m)
		}
		if !slices.Contains(a.Majors, v.Plan.UpgradeTo) {
			return fmt.Sprintf("%s runs an image without PostgreSQL %s", m, v.Plan.UpgradeTo)
		}
		if a.DataMajor != v.Plan.Run {
			return fmt.Sprintf("%s holds PostgreSQL %s data, not %s", m, a.DataMajor, v.Plan.Run)
		}
		// The spec update that names the target reaches members one at a
		// time; the upgrade waits until it has reached every member, so no
		// member is redeployed during it.
		if a.Target != v.Plan.UpgradeTo {
			return fmt.Sprintf("%s's spec does not yet ask for PostgreSQL %s", m, v.Plan.UpgradeTo)
		}
		// A member holds its data at the root until its layout conversion has
		// moved it; the conversion stops its Patroni, so the upgrade begins
		// only once every member runs the versioned layout.
		if a.RootLayout {
			return fmt.Sprintf("%s has not yet moved its data into the versioned layout", m)
		}
	}
	return ""
}

// keptReplica is the replica that keeps the old data until the rest have
// recloned: the first other member by name, so every member agrees.
func keptReplica(members []string, leader string) string {
	others := make([]string, 0, len(members))
	for _, m := range members {
		if m != leader {
			others = append(others, m)
		}
	}
	sort.Strings(others)
	if len(others) == 0 {
		return ""
	}
	return others[0]
}
