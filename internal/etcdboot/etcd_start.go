package etcdboot

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	myerrors "github.com/RunOnFlux/flux-pg-cluster/internal/errors"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
	"github.com/RunOnFlux/flux-pg-cluster/internal/identity"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/pgdata"
	"github.com/RunOnFlux/flux-pg-cluster/internal/proc"
	"github.com/RunOnFlux/flux-pg-cluster/internal/settings"
)

// etcdToken begins the token of every etcd cluster an agent forms.
const etcdToken = "postgres-cluster-token"

// RunEtcdStart preserves durable Raft state, joins only the pinned database's
// DCS, and rebuilds a control plane only around proven existing PGDATA.
// An explicitly enabled, unanimously confirmed empty deployment can also create
// one seed database. No existing PostgreSQL data is deleted or reinitialized.
// etcdStart is the etcd start's progress: what it found, and the state etcd
// is to be started in once that is decided.
type etcdStart struct {
	cfg      *config.Config
	dataDir  string   // etcd's data directory
	hint     string   // the cycle's hint to form etcd anew
	token    string   // etcd's cluster token
	otherIPs []string // the other members the cluster environment lists
	// state is etcd's --initial-cluster-state once decided: "existing" for
	// data to start as it is or a cluster joined, "new" for one to form.
	state       string
	forceRejoin bool // join as a new member whatever a peer lists
	dataPresent bool // etcd's data directory held a member's state at the start
}

// RunEtcdStart starts this member's etcd: with the data it has, as a member
// joining the cluster the others run, or as the first member of a new one. It
// forms a new cluster only where decideBootstrap or the cycle's hint allow it.
func RunEtcdStart(args []string) {
	pkglog.Infof("ETCD STARTING (Go agent): %s", time.Now().Format(time.RFC3339))

	cfg, err := member.Load()
	if err != nil {
		pkglog.Fatalf("cannot read %s: %v", config.ClusterEnvFile, err)
	}

	pkglog.Infof("NAME=%s SSL=%v INITIAL_CLUSTER=%s", cfg.MemberName, cfg.TLSEnabled, cfg.EtcdInitialCluster)

	s := &etcdStart{cfg: cfg, dataDir: paths.EtcdData, hint: paths.FormEtcdAnew, token: etcdToken,
		otherIPs: member.OtherIPsFromInitialCluster(cfg.EtcdInitialCluster, cfg.MemberName)}
	if identity.EtcdHasLocalState(s.dataDir) && identity.EtcdDirectoryIsFromEarlier(s.dataDir, paths.PostgresMount, cfg.MemberAddress) {
		pkglog.Warnf("etcd's directory is from earlier: this member has used another one since. Its state is set aside")
		if err := identity.ArchiveEtcdData(s.dataDir); err != nil {
			pkglog.Fatalf("archive etcd data: %v", err)
		}
	}
	s.forceRejoin = !identity.EtcdHasLocalState(s.dataDir)
	s.dataPresent = identity.EtcdHasLocalState(s.dataDir)

	if s.dataPresent {
		s.settleExistingData()
	}
	if s.state == "" && !s.dataPresent {
		s.formOnHintWithoutData()
	}
	if s.state == "" {
		s.joinOrForm()
	}
	pkglog.Infof("CLUSTER_STATE=%s", s.state)
	s.start()
}

// existingDataAction is what the etcd start does with data it found.
type existingDataAction int

const (
	startExistingData existingDataAction = iota // start etcd on the data as it is
	archiveAndRejoin                            // set the data aside and join as a new member
)

// decideExistingData says what to do with etcd data this member holds: start
// on it when a peer lists this member or when no peer answers, and set it
// aside to join anew when a peer answers and does not list this member.
func decideExistingData(anyPeerReachable, peerKnowsUs bool) (existingDataAction, string) {
	switch {
	case anyPeerReachable && peerKnowsUs:
		return startExistingData, "live peer confirms this member — preserving local etcd data"
	case anyPeerReachable:
		return archiveAndRejoin, "live peer does not recognize this member — archiving local etcd data for an identity-checked rejoin"
	}
	return startExistingData, "no peers reachable — preserving and starting existing etcd state"
}

// membersOf asks the etcd at an address for its member list, which it gives with
// a quorum only.
func membersOf(cfg *config.Config) func(ip string) ([]etcdmgr.Member, error) {
	return func(ip string) ([]etcdmgr.Member, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		members, err := member.EtcdAt(cfg, ip, cfg.HostEtcdClientPort).MemberList(ctx)
		if err == nil && len(members) == 0 {
			err = errors.New("an empty member list")
		}
		return members, err
	}
}

// settleExistingData asks the first peer that answers whether it lists this
// member, without starting an etcd on the data first: a stale etcd would send
// Raft messages of a high term and disturb the cluster.
func (s *etcdStart) settleExistingData() {
	cfg := s.cfg
	pkglog.Infof("data directory present; checking peers...")
	anyPeerReachable := false
	peerKnowsUs := false
	for ip, members := range member.Answering(s.otherIPs, membersOf(cfg)) {
		anyPeerReachable = true
		vctx, vcancel := context.WithTimeout(context.Background(), 20*time.Second)
		identityErr := identity.ValidatePeerCluster(vctx, cfg, member.EtcdAt(cfg, ip, cfg.HostEtcdClientPort))
		vcancel()
		if identityErr != nil {
			pkglog.Fatalf("refusing etcd convergence: %v", identityErr)
		}
		if etcdmgr.FindByName(members, cfg.MemberName) != nil {
			pkglog.Infof("peer %s knows about us", ip)
			peerKnowsUs = true
		} else {
			pkglog.Infof("peer %s does not know about us (we may have been removed)", ip)
		}
		break
	}

	action, why := decideExistingData(anyPeerReachable, peerKnowsUs)
	pkglog.Infof("%s", why)
	if action == startExistingData {
		s.state = "existing"
		return
	}
	if err := identity.ArchiveEtcdData(s.dataDir); err != nil {
		pkglog.Fatalf("archive etcd data: %v", err)
	}
	s.forceRejoin = true
}

// formOnHintWithoutData takes the cycle's hint when this member's etcd
// directory is empty. The cycle gave the hint after repeated unanimous
// evidence that this member is the authority; with no old cluster to force,
// the hint is consumed before the wait for peers, the authority is checked
// again here, and a new single-member etcd is formed at once. Consuming it
// also keeps it from being applied later, should a peer come back meanwhile.
func (s *etcdStart) formOnHintWithoutData() {
	cfg := s.cfg
	if !cfg.RebuildEtcdAroundKeptData || !files.DirExists(filepath.Join(pgdata.DataDir(), "global")) {
		_ = os.Remove(s.hint)
		return
	}
	state, hinted := consumeEmptyDCSRecoveryHint(cfg, s.dataDir, s.hint, decideBootstrap)
	if !hinted {
		return
	}
	if state == "new" {
		s.state = state
		configureSingleMemberBootstrap(cfg)
		pkglog.Warnf("empty-DCS recovery hint authorized — bootstrapping selected PostgreSQL authority immediately")
	} else {
		pkglog.Errorf("empty-DCS recovery hint rejected by current peer evidence — returning to safe discovery")
	}
}

// failedJoinAction is what follows when no cluster could be joined.
type failedJoinAction int

const (
	refuseSplitBrain     failedJoinAction = iota // peers answered and the join failed: forming here would make a second cluster
	refuseAfterArchive                           // this member set its etcd data aside to rejoin: it does not form
	giveUpAsNonCandidate                         // only the candidate, or a member that may form around its data, goes on
	evaluateBootstrap                            // ask decideBootstrap whether a new cluster may form here
)

// decideAfterFailedJoin says what follows a join that found no cluster. A new
// installation forms on its candidate alone; a member holding data that may
// form around it goes on to decideBootstrap whatever its place in the order,
// and decideBootstrap asks for unanimous proof that it is the one authority.
func decideAfterFailedJoin(splitBrainRisk, rejoinForcedWithData bool, mayEvaluate func() bool) failedJoinAction {
	switch {
	case splitBrainRisk:
		return refuseSplitBrain
	case rejoinForcedWithData:
		return refuseAfterArchive
	case !mayEvaluate():
		return giveUpAsNonCandidate
	}
	return evaluateBootstrap
}

// joinOrForm joins the cluster the other members run, or forms a new one
// where that is allowed. Every member waits through the configured window:
// the candidate must not take a few failed connections, while Flux still
// places the app, for a new deployment.
func (s *etcdStart) joinOrForm() {
	cfg := s.cfg
	pkglog.Infof("no data directory — attempting to join existing cluster")
	candidate := bootstrapCandidate(cfg.EtcdInitialCluster)
	isCandidate := cfg.MemberName == candidate
	maxRetries := cfg.EtcdJoinMaxRetries
	if !isCandidate && maxRetries < 60 {
		maxRetries = 60
	}
	state, joinedInitial, err := tryJoinExisting(cfg, member.EtcdTLS(cfg), s.otherIPs, s.forceRejoin, maxRetries)
	if err == nil {
		s.state = state
		if joinedInitial != "" {
			cfg.EtcdInitialCluster = joinedInitial
			pkglog.Infof("rebuilt ETCD_INITIAL_CLUSTER from actual members: %s", joinedInitial)
		}
		return
	}
	switch decideAfterFailedJoin(myerrors.IsSplitBrainRisk(err), s.forceRejoin && s.dataPresent, func() bool {
		return mayEvaluateBootstrap(isCandidate, mayFormAroundData(cfg, pgdata.DataDir()), files.DirExists(filepath.Join(pgdata.DataDir(), "global")))
	}) {
	case refuseSplitBrain:
		pkglog.Errorf("SPLIT-BRAIN GUARD: peers reachable but join failed — refusing to bootstrap new cluster")
		os.Exit(1)
	case refuseAfterArchive:
		pkglog.Errorf("rejoin was forced after archive but no peer reachable — refusing unsafe bootstrap")
		os.Exit(1)
	case giveUpAsNonCandidate:
		pkglog.Errorf("non-candidate %s could not reach any peer after %d attempts — exiting (supervisor will retry)", cfg.MemberName, maxRetries)
		os.Exit(1)
	}
	state = decideBootstrap(cfg, s.dataDir)
	if state == "" {
		// Flux's list is incomplete for a while when a deployment is placed.
		// Exiting at once would use up the supervisor's start retries and leave
		// etcd FATAL before the cycle has written the whole list. Staying up
		// past the supervisor's startsecs makes this program RUNNING, after
		// which it is restarted with the settings read anew.
		delay := bootstrapRetryDelay(cfg.EtcdJoinRetryDelaySeconds)
		pkglog.Infof("bootstrap not yet safe — retrying after %s", delay)
		time.Sleep(delay)
		os.Exit(1)
	}
	s.state = state
	// A single member forms the cluster, so the others can be added at once.
	// A list of several with state "new" needs every listed member to start at
	// the same time, which members that join by being added never do.
	configureSingleMemberBootstrap(cfg)
}

// FormFromOwnKeys replaces this member's etcd state, in dataDir, with that of a
// new cluster of one that holds the same keys. etcd must be stopped, and the
// caller must know that the old state can give no quorum again. The old state
// goes to the archives once the new one is complete; a stop between the two
// leaves a member without etcd state, which recovers as one.
func FormFromOwnKeys(cfg *config.Config, dataDir string) error {
	token, err := identity.NewDCSBootstrapToken(etcdToken)
	if err != nil {
		return err
	}
	err = identity.ReplaceEtcdState(dataDir, func(into string) error {
		return etcdmgr.RestoreAlone(context.Background(), dataDir, into, cfg.MemberName, member.OwnPeerURL(cfg), token)
	})
	if err == nil {
		recordSoleVoter(cfg.MemberAddress)
	}
	return err
}

// start replaces this program with etcd.
func (s *etcdStart) start() {
	cfg := s.cfg
	if s.state == "new" {
		token, err := identity.NewDCSBootstrapToken(s.token)
		if err != nil {
			pkglog.Fatalf("create control-plane identity: %v", err)
		}
		s.token = token
	}
	args := buildEtcdArgs(cfg, s.dataDir, s.token, s.state, member.EtcdTLS(cfg))
	pkglog.Infof("starting etcd: etcd %s", strings.Join(args, " "))
	if s.state == "existing" {
		_ = proc.Start(proc.EtcdVote)
	}
	// Before etcd runs: a directory it has run on must be known for the last one.
	if err := identity.MarkEtcdDirectory(s.dataDir, paths.PostgresMount, cfg.MemberAddress); err != nil {
		pkglog.Fatalf("%v", err)
	}
	// The mark of a restart is written before etcd replaces this program, so
	// the cycle's wait after a restart counts from now and it does not take
	// the starting etcd for an unavailable one.
	member.MarkEtcdRestart()
	// The mark that the directory was written through etcd's v3 API. Nothing
	// decides by it: etcd 3.5 reads the data of 3.3, and Patroni elects anew on
	// an empty v3 keyspace with PostgreSQL's data kept.
	if err := os.MkdirAll(s.dataDir, 0o755); err == nil {
		_ = os.WriteFile(s.dataDir+"/.etcd3_api", []byte("etcd3\n"), 0o644)
	}
	bin, err := exec.LookPath("etcd")
	if err != nil {
		pkglog.Fatalf("etcd binary not found: %v", err)
	}
	if err := syscall.Exec(bin, append([]string{"etcd"}, args...), etcdEnviron(os.Environ(), args)); err != nil {
		pkglog.Fatalf("exec etcd: %v", err)
	}
}

// etcdEnviron is the environment etcd starts with: the agent's own, without
// any ETCD_* variable that names a flag the agent also passes. etcd refuses to
// start when one setting arrives both ways; the agent's flag wins, and every
// other ETCD_* setting in the spec still reaches etcd.
func etcdEnviron(environ, args []string) []string {
	passed := map[string]bool{}
	for _, a := range args {
		name, _, _ := strings.Cut(strings.TrimPrefix(a, "--"), "=")
		passed["ETCD_"+strings.ToUpper(strings.ReplaceAll(name, "-", "_"))] = true
	}
	out := make([]string, 0, len(environ))
	for _, kv := range environ {
		key, _, _ := strings.Cut(kv, "=")
		if !passed[key] {
			out = append(out, kv)
		}
	}
	return out
}

func consumeEmptyDCSRecoveryHint(cfg *config.Config, dataDir, flagFile string,
	decide func(*config.Config, string) string) (string, bool) {
	if !files.Exists(flagFile) {
		return "", false
	}
	// The hint is one-shot. A stale hint must never survive a failed
	// validation and later apply to an etcd cluster that another node recovered.
	_ = os.Remove(flagFile)
	return decide(cfg, dataDir), true
}

func configureSingleMemberBootstrap(cfg *config.Config) {
	cfg.EtcdInitialCluster = cfg.MemberName + "=" + member.OwnPeerURL(cfg)
	pkglog.Infof("single-candidate bootstrap: ETCD_INITIAL_CLUSTER shrunk to %s", cfg.EtcdInitialCluster)
	recordSoleVoter(cfg.MemberAddress)
}

// recordSoleVoter writes this member as the cluster's one present member, which
// it is in the etcd about to be formed. The proxies route by the present
// members: left for the agent's cycle to write, they stay closed for up to an
// interval after PostgreSQL leads again. The settings are read anew for it,
// since this start's own copy holds the shrunk initial cluster.
func recordSoleVoter(address string) {
	stored, err := member.Load()
	if err != nil {
		pkglog.Warnf("present members: %v", err)
		return
	}
	if stored.EtcdVoters == address {
		return
	}
	stored.EtcdVoters, stored.PatroniEtcdHosts = address, PatroniEtcdHosts(stored, []string{address})
	if err := stored.WriteClusterEnv(); err != nil {
		pkglog.Warnf("present members: %v", err)
		return
	}
	pkglog.Infof("present members: %s, the member this cluster is formed around", address)
}

func bootstrapRetryDelay(configuredSeconds int) time.Duration {
	// Supervisor's default startsecs is one second. Keep this process alive for
	// at least two seconds so an intentional safety exit is treated as a runtime
	// failure and autorestart=true keeps retrying instead of entering FATAL.
	if configuredSeconds < 2 {
		configuredSeconds = 2
	}
	return time.Duration(configuredSeconds) * time.Second
}

// mayFormAroundData reports whether a cluster may be formed around the database
// in dataDir: to recover one that lost its etcd, where the spec allows it, or to
// start one that was created and has not run yet.
func mayFormAroundData(cfg *config.Config, dataDir string) bool {
	return cfg.RebuildEtcdAroundKeptData || files.Exists(FirstCreationMarker(dataDir)) && identity.PostgresDurableRole(dataDir) == "primary"
}

func mayEvaluateBootstrap(isDeterministicCandidate, mayFormAroundData, hasPGData bool) bool {
	return isDeterministicCandidate || (mayFormAroundData && hasPGData)
}

// tryJoinExisting attempts to contact each known peer and register via member add.
// Returns (state, rebuiltInitialCluster, error). joinedInitial is the new
// ETCD_INITIAL_CLUSTER string derived from actual registered members (needed
// to satisfy etcd v3.3's "member count is unequal" check).
func tryJoinExisting(cfg *config.Config, sslOpts, otherIPs []string, forceRejoin bool, maxRetries int) (string, string, error) {
	return tryJoinExistingWithLoader(cfg, sslOpts, otherIPs, forceRejoin || !identity.EtcdHasLocalState(paths.EtcdData), maxRetries, config.LoadClusterEnv)
}

func tryJoinExistingWithLoader(cfg *config.Config, sslOpts, otherIPs []string, forceRejoin bool, maxRetries int,
	loadClusterEnv func(*config.Config) error) (string, string, error) {
	if maxRetries < 1 {
		maxRetries = 1
	}

	anyReachable := false

	for attempt := 1; attempt <= maxRetries; attempt++ {
		// The reconciliation daemon may replace an incomplete startup topology
		// while this process is waiting for Flux placement to settle. Refresh the
		// inputs, not only the network operation, on every attempt. Keep the last
		// usable snapshot if a concurrent read temporarily fails.
		if err := loadClusterEnv(cfg); err != nil {
			pkglog.Warnf("cannot refresh %s for peer discovery: %v", config.ClusterEnvFile, err)
		} else {
			otherIPs = member.OtherIPsFromInitialCluster(cfg.EtcdInitialCluster, cfg.MemberName)
		}
		delay := time.Duration(cfg.EtcdJoinRetryDelaySeconds) * time.Second
		peerURL := member.OwnPeerURL(cfg)
		pkglog.Infof("peer discovery attempt %d/%d", attempt, maxRetries)
		for ip, members := range member.Answering(otherIPs, membersOf(cfg)) {
			ec := etcdmgr.New(fmt.Sprintf("%s://%s:%d", cfg.EtcdProtocol(), ip, cfg.HostEtcdClientPort), sslOpts)
			anyReachable = true
			vctx, vcancel := context.WithTimeout(context.Background(), 20*time.Second)
			identityErr := identity.ValidatePeerCluster(vctx, cfg, ec)
			vcancel()
			if identityErr != nil {
				pkglog.Warnf("refusing peer %s: %v", ip, identityErr)
				continue
			}

			existing := etcdmgr.FindByName(members, cfg.MemberName)
			if existing == nil {
				existing = etcdmgr.FindByPeerURL(members, peerURL)
			}
			if existing != nil {
				isGhost := existing.Unstarted || existing.Name == ""
				if isGhost || forceRejoin {
					reason := "force-rejoin (data wiped)"
					if isGhost {
						reason = "ghost registration"
					}
					pkglog.Infof("removing stale member entry (%s) on %s id=%s", reason, ip, existing.ID)
					rctx, rcancel := context.WithTimeout(context.Background(), 10*time.Second)
					removeErr := ec.MemberRemove(rctx, existing.ID)
					rcancel()
					if removeErr != nil {
						pkglog.Warnf("remove stale member: %v", removeErr)
						continue
					}
					time.Sleep(2 * time.Second)
					// fall through to member add
				} else {
					pkglog.Infof("already registered — starting as existing")
					return "existing", "", nil
				}
			}

			pkglog.Infof("adding this node to the existing cluster as learner via %s", ip)
			actx, acancel := context.WithTimeout(context.Background(), 10*time.Second)
			err := ec.MemberAddLearner(actx, cfg.MemberName, peerURL)
			acancel()
			if err != nil {
				if strings.Contains(err.Error(), "too many learner members") {
					// Another node is already syncing as a learner. etcd v3 allows
					// only 1 learner at a time. Break the IP loop and retry after
					// the delay — the existing learner should be promoted soon.
					pkglog.Infof("another learner is already syncing — will retry after %s", delay)
					anyReachable = true
					break
				}
				pkglog.Warnf("member add-learner via %s failed: %v", ip, err)
				continue
			}

			// Rebuild ETCD_INITIAL_CLUSTER from actual registered members so
			// etcd doesn't reject startup with "member count is unequal".
			pctx, pcancel := context.WithTimeout(context.Background(), 5*time.Second)
			updated, listErr := ec.MemberList(pctx)
			pcancel()
			if listErr != nil {
				pkglog.Warnf("read registered members: %v", listErr)
				continue
			}
			rebuilt := rebuildInitialCluster(updated, cfg.MemberName, peerURL)
			pkglog.Infof("successfully registered in existing cluster as learner")
			return "existing", rebuilt, nil
		}

		if attempt < maxRetries {
			pkglog.Infof("retrying in %s...", delay)
			time.Sleep(delay)
		}
	}

	if anyReachable {
		return "", "", myerrors.NewSplitBrainRisk()
	}
	return "", "", myerrors.NewNoPeersReachable()
}

// rebuildInitialCluster constructs an --initial-cluster value from the actual
// registered members. For unstarted (no name) members, we assign our own name
// if the peer URL matches ours; otherwise we skip them.
func rebuildInitialCluster(members []etcdmgr.Member, memberName, memberPeerURL string) string {
	var parts []string
	for _, m := range members {
		if m.PeerURLs == "" {
			continue
		}
		name := m.Name
		if name == "" {
			if m.PeerURLs == memberPeerURL {
				name = memberName
			} else {
				continue
			}
		}
		parts = append(parts, name+"="+m.PeerURLs)
	}
	return strings.Join(parts, ",")
}

// decideBootstrap preserves existing databases. Automatic creation requires an
// opt-in and repeated authenticated empty-state evidence from the full deployment.
// moveBootstrapBlocked says why this member may not form the empty cluster a
// move copies its source into, or "" when it may: the same local evidence as a
// new cluster's, without initdb; the identity pinned is the source's.
func moveBootstrapBlocked(cfg *config.Config, mount, etcdDataDir string) string {
	switch {
	case !identity.DirectoryIsEmpty(mount):
		return "the data volume holds files"
	case !identity.EtcdDataDirectoryIsFresh(etcdDataDir):
		return "this member has etcd state"
	case cfg.MemberName != bootstrapCandidate(cfg.EtcdInitialCluster):
		return "not the bootstrap candidate"
	case cfg.HostProxyPort <= 0 || cfg.PostgresReplicationPassword == "":
		return "authenticated peer probes are unavailable"
	}
	return ""
}

// configChangedDuringConfirmation reports whether the updater changed the
// topology or identity while the peers were being confirmed.
func configChangedDuringConfirmation(cfg *config.Config) bool {
	latest := *cfg
	return config.LoadClusterEnv(&latest) != nil ||
		latest.EtcdInitialCluster != cfg.EtcdInitialCluster ||
		latest.AppName != cfg.AppName || latest.PatroniScope != cfg.PatroniScope ||
		latest.ExpectedSystemID != cfg.ExpectedSystemID ||
		latest.PostgresReplicationPassword != cfg.PostgresReplicationPassword ||
		latest.CreateClusterWhenEmpty != cfg.CreateClusterWhenEmpty ||
		latest.MoveFrom != cfg.MoveFrom
}

func decideBootstrap(cfg *config.Config, dataDir string) string {
	etcdDataEmpty := !identity.EtcdHasLocalState(dataDir)
	pgDataEmpty := !files.Exists(filepath.Join(pgdata.DataDir(), "global", "pg_control"))
	if src, moving, _ := cfg.MoveSource(); moving && pgDataEmpty {
		// Patroni's standby bootstrap copies the source; etcd forms empty.
		if reason := moveBootstrapBlocked(cfg, paths.PostgresMount, dataDir); reason != "" {
			pkglog.Errorf("move bootstrap blocked: %s", reason)
			return ""
		}
		if err := checkEtcdMount(); err != nil {
			pkglog.Errorf("move bootstrap blocked: %v", err)
			return ""
		}
		if !identity.ConfirmFreshClusterWithPeers(cfg, cfg.ExpectedSystemID) {
			return ""
		}
		if configChangedDuringConfirmation(cfg) {
			pkglog.Errorf("move bootstrap cancelled: configuration changed during confirmation")
			return ""
		}
		if !identity.EtcdDataDirectoryIsFresh(dataDir) || identity.PostgresListening(cfg) {
			return ""
		}
		pkglog.Warnf("MOVE: forming an empty cluster that copies %s", src.App)
		return "new"
	}
	if pgDataEmpty && cfg.CreateClusterWhenEmpty {
		if cfg.ExpectedSystemID != "" || !identity.DirectoryIsEmpty(paths.PostgresMount) ||
			!identity.EtcdDataDirectoryIsFresh(dataDir) ||
			cfg.MemberName != bootstrapCandidate(cfg.EtcdInitialCluster) ||
			cfg.HostProxyPort <= 0 || cfg.PostgresReplicationPassword == "" {
			pkglog.Errorf("automatic creation blocked: data/identity survives, not the candidate, or authenticated peer probes are unavailable")
			return ""
		}
		if err := checkEtcdMount(); err != nil {
			pkglog.Errorf("automatic creation blocked: %v", err)
			return ""
		}
		if !identity.ConfirmFreshClusterWithPeers(cfg, "") {
			return ""
		}
		// The updater may change topology/identity while confirmations are in
		// flight. Discard this attempt instead of creating from an old snapshot.
		if configChangedDuringConfirmation(cfg) {
			pkglog.Errorf("automatic creation cancelled: configuration changed during confirmation")
			return ""
		}
		// Recheck local state after the peer observation window and immediately
		// before initdb. Partial/failed initialization is retained for inspection.
		if !identity.EtcdDataDirectoryIsFresh(dataDir) || identity.PostgresListening(cfg) {
			return ""
		}
		pkglog.Warnf("AUTOMATIC DATABASE CREATION: every declared instance confirmed empty data; external backups are operator-managed")
		newDir, err := pgdata.NewClusterDataDir()
		if err == nil {
			err = initializePostgresCluster(cfg, paths.PostgresMount, newDir)
		}
		if err != nil {
			pkglog.Errorf("automatic database creation failed; preserving all files: %v", err)
			return ""
		}
		id, err := identity.ExpectedSystemID(cfg)
		if err != nil {
			pkglog.Errorf("read created database identity: %v", err)
			return ""
		}
		cfg.ExpectedSystemID = id
		return "new"
	}
	if etcdDataEmpty && !pgDataEmpty && mayFormAroundData(cfg, pgdata.DataDir()) {
		authority, safe, reason := identity.ConfirmRecoveryAuthorityWithPeers(cfg)
		if safe && authority.IP == cfg.MemberAddress {
			if member.AnyDCSQuorum(cfg) {
				pkglog.Infof("DCS recovery cancelled: quorum has returned")
				return ""
			}
			pkglog.Warnf("rebuilding DCS for preserved PostgreSQL %s", authority.SystemID)
			return "new"
		}
		pkglog.Errorf("DCS recovery blocked: %s", reason)
	}
	pkglog.Errorf("empty-cluster bootstrap disabled; create-cluster or restore the pinned database")
	return ""
}

// bootstrapCandidate returns the lexicographically smallest member name from
// ETCD_INITIAL_CLUSTER. This is deterministic across all nodes given the same
// initial cluster string.
func bootstrapCandidate(initial string) string {
	var names []string
	for _, p := range strings.Split(initial, ",") {
		if i := strings.Index(p, "="); i > 0 {
			names = append(names, strings.TrimSpace(p[:i]))
		}
	}
	if len(names) == 0 {
		return ""
	}
	smallest := names[0]
	for _, n := range names[1:] {
		if n < smallest {
			smallest = n
		}
	}
	return smallest
}

// etcdCompactionArgs bound the keyspace history etcd keeps. Patroni rewrites
// its leader, member and status keys every loop and etcd keeps every revision
// until it is compacted, so without them the backend grows until it reaches
// its quota, raises NOSPACE and refuses the writes Patroni needs to hold the
// leader lock. Patroni reads only current values.
func etcdCompactionArgs(retention string) []string {
	if d, err := time.ParseDuration(retention); err != nil || d <= 0 {
		pkglog.Warnf("ETCD_AUTO_COMPACTION_RETENTION=%q is not a positive duration; using %s", retention, config.DefaultEtcdAutoCompactionRetention)
		retention = config.DefaultEtcdAutoCompactionRetention
	}
	return []string{
		"--auto-compaction-mode=periodic",
		"--auto-compaction-retention=" + retention,
	}
}

func etcdTimerArgs(heartbeatMS, electionMS int) []string {
	heartbeat, election := settings.EtcdTimers(heartbeatMS, electionMS)
	if heartbeat != heartbeatMS || election != electionMS {
		pkglog.Warnf("etcd heartbeat %d ms / election timeout %d ms is not valid; using %d / %d",
			heartbeatMS, electionMS, heartbeat, election)
	}
	return []string{
		fmt.Sprintf("--heartbeat-interval=%d", heartbeat),
		fmt.Sprintf("--election-timeout=%d", election),
	}
}

// buildEtcdArgs constructs the argument list for the etcd binary.
func buildEtcdArgs(cfg *config.Config, dataDir, token, state string, sslOpts []string) []string {
	args := []string{
		"--name=" + cfg.MemberName,
		fmt.Sprintf("--listen-client-urls=%s://0.0.0.0:%d", cfg.EtcdProtocol(), cfg.EtcdClientPort),
		fmt.Sprintf("--advertise-client-urls=%s://%s:%d", cfg.EtcdProtocol(), cfg.MemberAddress, cfg.HostEtcdClientPort),
		fmt.Sprintf("--listen-peer-urls=%s://0.0.0.0:%d", cfg.EtcdProtocol(), cfg.EtcdPeerPort),
		fmt.Sprintf("--initial-advertise-peer-urls=%s://%s:%d", cfg.EtcdProtocol(), cfg.MemberAddress, cfg.HostEtcdPeerPort),
		"--initial-cluster=" + cfg.EtcdInitialCluster,
		"--initial-cluster-state=" + state,
		"--initial-cluster-token=" + token,
		"--data-dir=" + dataDir,
	}
	args = append(args, etcdCompactionArgs(cfg.EtcdAutoCompactionRetention)...)
	args = append(args, etcdTimerArgs(cfg.EtcdHeartbeatIntervalMS, cfg.EtcdElectionTimeoutMS)...)
	if len(sslOpts) > 0 {
		// Reformat: etcd's client SSL flags differ from etcdctl's.
		// In SSL mode we mirror the shell script's explicit flag list.
		args = append(args,
			"--cert-file=/etc/ssl/cluster/etcd/client.crt",
			"--key-file=/etc/ssl/cluster/etcd/client.key",
			"--trusted-ca-file=/etc/ssl/cluster/ca/ca.crt",
			"--client-cert-auth",
			"--peer-cert-file=/etc/ssl/cluster/etcd/peer.crt",
			"--peer-key-file=/etc/ssl/cluster/etcd/peer.key",
			"--peer-trusted-ca-file=/etc/ssl/cluster/ca/ca.crt",
			"--peer-client-cert-auth",
		)
	}
	return args
}
