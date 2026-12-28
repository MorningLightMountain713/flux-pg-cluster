package cycle

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/access"
	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
	"github.com/RunOnFlux/flux-pg-cluster/internal/fluxapi"
	"github.com/RunOnFlux/flux-pg-cluster/internal/identity"
	"github.com/RunOnFlux/flux-pg-cluster/internal/keys"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
	"github.com/RunOnFlux/flux-pg-cluster/internal/move"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/patronicfg"
	"github.com/RunOnFlux/flux-pg-cluster/internal/pgdata"
	"github.com/RunOnFlux/flux-pg-cluster/internal/placement"
	"github.com/RunOnFlux/flux-pg-cluster/internal/proc"
	"github.com/RunOnFlux/flux-pg-cluster/internal/settings"
	"github.com/RunOnFlux/flux-pg-cluster/internal/upgrade"
	"github.com/RunOnFlux/flux-pg-cluster/internal/wal"
)

// agent is what the cycle's program holds for as long as it runs: the
// member's settings, the Flux API, and what one cycle leaves for the next.
type agent struct {
	cfg   *config.Config
	flux  *fluxapi.Client
	marks cycleMarks
	// newClusterHintEvery is the least time, in seconds, between two hints to
	// form etcd anew.
	newClusterHintEvery int
	placement           *placement.PlacementState
	links               *placement.SharedLinks
	moveInit            *move.InitObservation
}

// cycleMarks are the files in which the cycle counts across its runs and
// leaves its hint for the etcd start. They outlive a restart of the agent in
// a running container.
type cycleMarks struct {
	DesiredState     string // how long Flux's list has stood still; files beside it count a member's failed probes
	NoQuorum         string // cycles in a row without a write quorum
	Unavailable      string // cycles in a row in which no etcd answered here
	FormEtcdAnew     string // the hint to the etcd start
	FormEtcdAnewLast string // when the hint was last given
}

// containerMarks are the marks at their places in a member's container.
func containerMarks() cycleMarks {
	return cycleMarks{DesiredState: paths.DesiredState, NoQuorum: paths.NoQuorumCount, Unavailable: paths.EtcdUnavailableCount,
		FormEtcdAnew: paths.FormEtcdAnew, FormEtcdAnewLast: paths.FormEtcdAnewLast}
}

// cycle is what one run of the cycle has observed so far. Each step reads
// what the steps before it found.
type cycle struct {
	*agent
	desired  []string           // the addresses Flux lists for the app
	stable   bool               // that list has stood still for the configured number of cycles
	etcd     *etcdmgr.Client    // the etcd that answers for this member
	quorum   bool               // a write went through
	noQuorum int                // cycles in a row without quorum, this one counted
	specs    settings.Agreement // the members' settings, read with quorum
	members  []etcdmgr.Member   // etcd's member list
}

// need is what a step waits for.
type need int

const (
	always     need = iota
	withQuorum      // a write to etcd went through in this cycle
)

// step is one thing the cycle does. run reports whether the cycle ends there.
type step struct {
	name  string
	needs need
	run   func(c *cycle) (end bool)
}

// during wraps a step that never ends the cycle.
func during(run func(c *cycle)) func(c *cycle) bool {
	return func(c *cycle) bool { run(c); return false }
}

// cycleSteps are the cycle's steps in their order. A step that needs a quorum
// is passed over in a cycle without one.
func cycleSteps() []step {
	return []step{
		{"desired members", always, (*cycle).readDesiredMembers},
		{"remember the membership", always, (*cycle).rememberMembership},
		{"find etcd", always, (*cycle).findEtcd},
		{"quorum probe", always, during((*cycle).probeQuorum)},
		{"major upgrade", withQuorum, func(c *cycle) bool { return upgrade.ReconcileMajorUpgrade(c.cfg, c.etcd, c.links) }},
		{"count cycles without quorum", always, during((*cycle).countNoQuorum)},
		{"record the cluster's ttl", withQuorum, during(func(c *cycle) { settings.RecordClusterTTL(paths.PatroniTTL, pgdata.DataDir(), time.Now()) })},
		{"Patroni's configuration", withQuorum, during((*cycle).reconcilePatroniConfiguration)},
		{"a move's stranded initialize key", withQuorum, during(func(c *cycle) { move.ReconcileMoveInitialize(c.cfg, c.etcd, c.moveInit) })},
		{"a move's source members", withQuorum, during(func(c *cycle) { move.ReconcileMoveSourceHosts(c.cfg, c.etcd) })},
		{"follow the app this cluster moved to", withQuorum, during(func(c *cycle) { move.ReconcileMovedTo(c.cfg, c.etcd) })},
		{"a stuck replica", withQuorum, during(func(c *cycle) { reconcileStuckReplica(c.cfg) })},
		{"the timeline's first segment", withQuorum, during(func(c *cycle) { wal.ReconcileTimelineSegment(c.cfg) })},
		{"etcd's leader off the primary", withQuorum, during(func(c *cycle) { placement.MoveEtcdLeaderOffPrimary(c.cfg, c.etcd) })},
		{"the REST API's certificate rule", withQuorum, during(func(c *cycle) { access.ReconcileRESTAccess(c.cfg, c.etcd) })},
		{"who may log in", withQuorum, during(func(c *cycle) { access.ReconcileClientAccess(c.cfg, c.etcd, c.specs) })},
		{"the data directory's layout", withQuorum, during(func(c *cycle) { upgrade.ReconcileLayout(c.cfg, c.etcd, c.stable) })},
		{"the roles' passwords", withQuorum, during(func(c *cycle) { reconcilePostgresCredentials(c.cfg) })},
		{"the failover priority", withQuorum, during(func(c *cycle) { reconcileFailoverPriority(c.cfg, c.etcd) })},
		{"the primary's placement", withQuorum, during(func(c *cycle) { placement.ReconcilePrimaryPlacement(c.cfg, c.etcd, c.stable, c.placement) })},
		{"rejoin an etcd rebuilt without this member", always, (*cycle).rejoinRebuiltEtcd},
		{"recover without quorum", always, (*cycle).recoverWithoutQuorum},
		{"etcd's members", always, (*cycle).listMembers},
		{"the placement cohort and etcd's voters", withQuorum, during(func(c *cycle) {
			identity.RememberPlacementCohort(c.cfg, c.etcd, c.members)
			recordVoters(c.cfg, c.members)
			if err := identity.KeepEtcdMark(paths.EtcdData, paths.PostgresMount, c.cfg.MemberAddress); err != nil {
				pkglog.Warnf("%v", err)
			}
		})},
		{"remember the committed members", always, (*cycle).rememberCommittedMembers},
		{"former members", withQuorum, during((*cycle).recordFormerMembers)},
		{"the initialize key", always, during(func(c *cycle) { checkPatroniSystemID(c.cfg, c.etcd) })},
		{"remove absent members", always, during((*cycle).removeAbsentMembers)},
		{"promote learners", always, during((*cycle).promoteLearners)},
		{"note an unsettled membership", always, during((*cycle).noteUnsettled)},
	}
}

// run takes the steps in order until one ends the cycle.
func (c *cycle) run(steps []step) {
	for _, s := range steps {
		if s.needs == withQuorum && !c.quorum {
			continue
		}
		if s.run(c) {
			return
		}
	}
}

// runCycle is one iteration of the agent's loop.
func (a *agent) runCycle() {
	(&cycle{agent: a}).run(cycleSteps())
}

// readDesiredMembers asks Flux where the app runs and counts how long the
// answer has stood still.
func (c *cycle) readDesiredMembers() bool {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	desiredIPs, err := c.flux.ListIPs(ctx, c.cfg.AppName)
	cancel()
	if err != nil {
		pkglog.Warnf("flux API error: %v — skipping cycle", err)
		return true
	}
	if len(desiredIPs) == 0 {
		pkglog.Warnf("empty Flux view: preserving committed membership")
	}
	c.desired = desiredIPs
	var stableCount int
	c.stable, stableCount = updateStateTracker(c.marks.DesiredState, strings.Join(desiredIPs, ","), c.cfg.MemberListStableCycles)
	pkglog.Infof("desired IPs (%d): %v — stable=%v (%d/%d)", len(desiredIPs), desiredIPs, c.stable, stableCount, c.cfg.MemberListStableCycles)
	return false
}

// rememberMembership keeps the cluster environment and Patroni's
// configuration on Flux's latest list, whatever its stability and etcd's
// health: a member that starts while the list changes, or while etcd is
// down, has the right peers at its next etcd start.
func (c *cycle) rememberMembership() bool {
	if err := updateClusterEnv(c.cfg, c.desired); err != nil {
		pkglog.Errorf("membership update blocked: %v", err)
		return true
	}
	if err := identity.RememberClusterAt(c.cfg, pgdata.DataDir(), member.CandidateIPs(c.cfg)); err != nil {
		pkglog.Errorf("cluster identity blocked: %v", err)
		return true
	}
	if err := identity.DropReturnedMembers(pgdata.DataDir(), c.desired); err != nil {
		pkglog.Errorf("former members: %v", err)
		return true
	}
	return false
}

// findEtcd picks the etcd that runs for this member. One without a quorum is
// found too: the steps that rejoin or recover are for it.
func (c *cycle) findEtcd() bool {
	endpoint := etcdHere(c.cfg)
	if endpoint == "" {
		pkglog.Warnf("etcd not reachable on local or external endpoint")
		c.handleEtcdUnreachable()
		return true
	}
	pkglog.Infof("using etcd endpoint: %s", endpoint)
	_ = os.WriteFile(c.marks.Unavailable, []byte("0"), 0o644)
	c.etcd = etcdmgr.New(endpoint, member.EtcdTLS(c.cfg))
	return false
}

// probeQuorum writes to etcd: a write that goes through had a quorum.
func (c *cycle) probeQuorum() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	c.quorum = c.etcd.SetWithTTL(ctx, keys.QuorumProbe, "1", 1) == nil
	cancel()
	pkglog.Infof("etcd write-quorum: %v", c.quorum)
}

func (c *cycle) countNoQuorum() {
	if data, err := os.ReadFile(c.marks.NoQuorum); err == nil {
		c.noQuorum, _ = strconv.Atoi(strings.TrimSpace(string(data)))
	}
	if c.quorum {
		_ = os.WriteFile(c.marks.NoQuorum, []byte("0"), 0o644)
		return
	}
	c.noQuorum++
	_ = os.WriteFile(c.marks.NoQuorum, []byte(strconv.Itoa(c.noQuorum)), 0o644)
	pkglog.Infof("no-quorum count: %d/%d", c.noQuorum, c.cfg.MemberListStableCycles)
	c.placement.Hold = placement.PlacementHold{}
}

// reconcilePatroniConfiguration reads the members' settings and brings
// Patroni's configuration in etcd to what they agree on. The settings it
// could read stay for the steps after it.
func (c *cycle) reconcilePatroniConfiguration() {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	specs, err := settings.MemberSpecs(ctx, c.cfg, c.etcd)
	cancel()
	c.specs = specs
	if err != nil {
		pkglog.Warnf("read the members' settings: %v", err)
		return
	}
	patronicfg.ReconcilePatroniDCSConfig(c.cfg, c.etcd, specs)
}

// sustainedNoQuorum reports whether etcd has been without quorum for the
// configured number of cycles.
func (c *cycle) sustainedNoQuorum() bool {
	return !c.quorum && c.noQuorum >= c.cfg.MemberListStableCycles
}

// rejoinRebuiltEtcd leaves this member's etcd state when the others run a
// cluster it is no part of: a quorum answered so, which no wait makes surer.
// The etcd start then finds no state and joins with its identity checked.
func (c *cycle) rejoinRebuiltEtcd() bool {
	if c.quorum || !member.EtcdRestartCooldownExpired() {
		return false
	}
	peer := identity.RebuiltWithoutUs(c.cfg)
	if peer == "" {
		return false
	}
	pkglog.Warnf("the cluster was rebuilt from %s without this member; setting its etcd state aside to rejoin", peer)
	member.MarkEtcdRestart()
	_ = proc.Stop(proc.Etcd)
	if err := identity.ArchiveEtcdData(paths.EtcdData); err != nil {
		pkglog.Errorf("archive etcd data: %v", err)
	}
	_ = proc.Start(proc.Etcd)
	return true
}

// recoverWithoutQuorum forms etcd anew around this member's data when it is
// the one authority. Never because it has data: during an ordinary quorum
// loss every replica has. Recovery needs authenticated agreement on either a
// sole copy of the data or, after the loss of all of etcd, one durable primary
// among matching replicas.
func (c *cycle) recoverWithoutQuorum() bool {
	if !c.cfg.RebuildEtcdAroundKeptData || !c.sustainedNoQuorum() || !c.stable || !files.DirExists(filepath.Join(pgdata.DataDir(), "global")) {
		return false
	}
	authority, safe, reason := identity.ConfirmRecoveryAuthorityWithPeers(c.cfg)
	if !safe {
		pkglog.Errorf("AUTOMATIC QUORUM RECOVERY BLOCKED: %s", reason)
	} else if authority.IP != c.cfg.MemberAddress {
		pkglog.Errorf("AUTOMATIC QUORUM RECOVERY BLOCKED: sole authority is %s, not this node", authority.NodeName)
	} else if newClusterHintDue(c.marks.FormEtcdAnewLast, c.newClusterHintEvery) {
		pkglog.Warnf("automatic recovery authorized: %s", reason)
		formEtcdAnew(c.cfg, member.EtcdTLS(c.cfg), authority.SystemID, c.marks.FormEtcdAnew, c.marks.FormEtcdAnewLast, c.marks.NoQuorum)
		return true
	}
	return false
}

func (c *cycle) listMembers() bool {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	members, err := c.etcd.MemberList(ctx)
	cancel()
	if err != nil {
		pkglog.Warnf("member list error: %v — skipping rest of cycle", err)
		return true
	}
	c.members = members
	return false
}

// rememberCommittedMembers keeps etcd's committed members among the known
// ones, also where Flux's first list was incomplete: a cluster that comes
// from a release without a membership history.
func (c *cycle) rememberCommittedMembers() bool {
	known := member.UnionIPs(member.CandidateIPs(c.cfg), member.MembersIPs(c.members, c.cfg.HostEtcdClientPort))
	if err := updateClusterEnv(c.cfg, known); err != nil {
		pkglog.Errorf("remember committed membership: %v", err)
		return true
	}
	if err := identity.RememberClusterAt(c.cfg, pgdata.DataDir(), member.CandidateIPs(c.cfg)); err != nil {
		pkglog.Errorf("remember committed membership: %v", err)
		return true
	}
	return false
}

func (c *cycle) recordFormerMembers() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := identity.RecordFormerMembers(ctx, c.cfg, c.etcd, pgdata.DataDir(), c.members, c.desired); err != nil {
		pkglog.Warnf("record the former members: %v", err)
	}
	cancel()
}

// removeAbsentMembers removes a member from etcd only with a write quorum, a
// settled list, and repeated direct failures to reach it. A member Flux no
// longer lists but that answers stays, and this member never removes itself.
func (c *cycle) removeAbsentMembers() {
	for _, m := range c.members {
		ip := member.ExtractHostFromURL(m.PeerURLs)
		track := c.marks.DesiredState + ".absent-" + strings.ReplaceAll(ip, ":", "_")
		if ip == "" || ip == c.cfg.MemberAddress || m.Name == c.cfg.MemberName || slices.Contains(c.desired, ip) || !c.stable || !c.quorum {
			_ = os.Remove(track)
			continue
		}
		if identity.ClusterMemberReachable(c.cfg, ip) {
			_ = os.Remove(track)
			continue
		}
		failed, _ := updateStateTracker(track, ip, c.cfg.MemberListStableCycles)
		if !failed {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		if err := c.etcd.MemberRemove(ctx, m.ID); err != nil {
			pkglog.Warnf("remove failed member %s: %v", ip, err)
		}
		cancel()
	}
}

// promoteLearners makes a voter of each learner among the wanted members that
// answers its health check. A learner refuses the member-list call, so it is
// asked over HTTP; etcd refuses a promotion while the learner is behind, and
// the next cycle asks again.
func (c *cycle) promoteLearners() {
	for _, m := range c.members {
		if !m.IsLearner || m.Name == "" {
			continue
		}
		learnerIP := member.ExtractHostFromURL(m.ClientURLs)
		if learnerIP == "" || !slices.Contains(member.CandidateIPs(c.cfg), learnerIP) {
			pkglog.Infof("skipping learner promotion for %s: ip=%q not in desired set", m.Name, learnerIP)
			continue
		}
		healthEndpoint := fmt.Sprintf("%s://%s:%d", c.cfg.EtcdProtocol(), learnerIP, c.cfg.HostEtcdClientPort)
		if !member.EtcdHealthReachable(healthEndpoint, c.cfg) {
			pkglog.Infof("learner %s (%s) not yet healthy — will retry promotion", m.Name, learnerIP)
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		if err := c.etcd.MemberPromote(ctx, m.ID); err != nil {
			pkglog.Warnf("promote learner %s (id=%s): %v — will retry", m.Name, m.ID, err)
		} else {
			pkglog.Infof("promoted learner %s (id=%s) to full voter", m.Name, m.ID)
		}
		cancel()
	}
}

func (c *cycle) noteUnsettled() {
	if !c.stable {
		pkglog.Infof("state not stable — skipping disruptive reconciliation")
	}
}

// reconcileFailoverPriority has Patroni prefer this member in a failover while
// others have their turn of an update to come.
func reconcileFailoverPriority(cfg *config.Config, ec *etcdmgr.Client) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	priority, err := settings.FailoverPriority(ctx, cfg, ec)
	if err != nil {
		return
	}
	changed, err := patronicfg.SetFailoverPriority(paths.PatroniConfig, priority)
	if err != nil {
		pkglog.Warnf("failover priority: %v", err)
	} else if changed {
		pkglog.Infof("failover priority %d", priority)
		proc.Signal("HUP", proc.Patroni)
	}
}
