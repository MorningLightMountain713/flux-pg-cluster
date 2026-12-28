package cycle

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/access"
	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdboot"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
	"github.com/RunOnFlux/flux-pg-cluster/internal/fluxapi"
	"github.com/RunOnFlux/flux-pg-cluster/internal/identity"
	"github.com/RunOnFlux/flux-pg-cluster/internal/keys"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
	"github.com/RunOnFlux/flux-pg-cluster/internal/move"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/patroni"
	"github.com/RunOnFlux/flux-pg-cluster/internal/pg"
	"github.com/RunOnFlux/flux-pg-cluster/internal/pgdata"
	"github.com/RunOnFlux/flux-pg-cluster/internal/placement"
	"github.com/RunOnFlux/flux-pg-cluster/internal/proc"
	"github.com/RunOnFlux/flux-pg-cluster/internal/proxy"
)

// RunDaemon is the agent's loop: every RECONCILE_INTERVAL_SECONDS one cycle, which
// keeps the member's etcd, Patroni and PostgreSQL in line with where Flux
// places the app and with what the members agree on.
func RunDaemon(args []string) {
	pkglog.Section("CLUSTER UPDATE DAEMON STARTING (Go agent)")
	pkglog.Infof("time: %s", time.Now().Format(time.RFC3339))

	cfg, err := member.Load()
	if err != nil {
		pkglog.Fatalf("cannot load %s: %v", config.ClusterEnvFile, err)
	}
	pkglog.Infof("MEMBER_NAME=%s MEMBER_ADDRESS=%s SSL=%v UPDATE_INTERVAL=%ds STABILITY=%d",
		cfg.MemberName, cfg.MemberAddress, cfg.TLSEnabled, cfg.ReconcileIntervalSeconds, cfg.MemberListStableCycles)

	a := &agent{cfg: cfg, flux: fluxapi.New(cfg.FluxAPIURL), marks: containerMarks(),
		newClusterHintEvery: config.EtcdNewClusterHintIntervalSeconds(),
		placement:           &placement.PlacementState{}, links: &placement.SharedLinks{}, moveInit: &move.InitObservation{}}

	go placement.WatchMemberLinks(cfg, a.links)
	go access.WatchOutsideLogins()

	for {
		pkglog.Section(fmt.Sprintf("CLUSTER UPDATE CYCLE - %s", time.Now().Format(time.RFC3339)))
		a.runCycle()
		pkglog.Infof("sleeping for %d seconds", cfg.ReconcileIntervalSeconds)
		time.Sleep(time.Duration(cfg.ReconcileIntervalSeconds) * time.Second)
	}
}

// etcdHere is where this member's etcd is asked, or "" when none runs. Its peer
// port says whether it runs: an etcd that has had no quorum since its start
// serves no client, and one that lost its quorum answers a health check only
// after seconds. The published port, where etcd listens too, is asked for an
// etcd that does not run in this container.
func etcdHere(cfg *config.Config) string {
	if _, err := member.OwnEtcdMembers(cfg); err == nil {
		return fmt.Sprintf("%s://127.0.0.1:%d", cfg.EtcdProtocol(), cfg.EtcdClientPort)
	}
	published := fmt.Sprintf("%s://%s:%d", cfg.EtcdProtocol(), cfg.MemberAddress, cfg.HostEtcdClientPort)
	if member.EtcdHealthReachable(published, cfg) {
		return published
	}
	return ""
}

// updateStateTracker reads/writes the stability tracker file and returns
// (isStable, stableCount).
func updateStateTracker(file, desired string, threshold int) (bool, int) {
	lastSig := ""
	count := 0
	if data, err := os.ReadFile(file); err == nil {
		lines := strings.SplitN(string(data), "\n", 3)
		if len(lines) >= 1 {
			lastSig = strings.TrimSpace(lines[0])
		}
		if len(lines) >= 2 {
			count, _ = strconv.Atoi(strings.TrimSpace(lines[1]))
		}
	}
	if desired == lastSig {
		count++
	} else {
		count = 1
	}
	_ = os.WriteFile(file, []byte(fmt.Sprintf("%s\n%d\n", desired, count)), 0o644)
	return count >= threshold, count
}

func newClusterHintDue(cooldownFile string, cooldownSecs int) bool {
	if cooldownSecs <= 0 {
		return true
	}
	data, err := os.ReadFile(cooldownFile)
	if err != nil {
		return true
	}
	last, _ := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
	elapsed := time.Now().Unix() - last
	if int(elapsed) < cooldownSecs {
		pkglog.Infof("etcd was formed anew %ds ago; not again within %ds", elapsed, cooldownSecs)
		return false
	}
	return true
}

// formEtcdAnew forms a new etcd around this member, which the caller has found to
// be the authority: from the keys its etcd holds, or empty where it holds none.
func formEtcdAnew(cfg *config.Config, sslOpts []string, systemID, flagFile, cooldownFile, noQuorumFile string) {
	if !cfg.RebuildEtcdAroundKeptData || member.AnyDCSQuorum(cfg) {
		pkglog.Infof("control-plane rebuild cancelled: recovery disabled or quorum has returned")
		return
	}

	pkglog.Section("QUORUM RECOVERY: FORMING ETCD ANEW")
	_ = os.WriteFile(cooldownFile, []byte(strconv.FormatInt(time.Now().Unix(), 10)), 0o644)
	_ = os.WriteFile(noQuorumFile, []byte("0"), 0o644)
	if identity.EtcdHasLocalState(paths.EtcdData) {
		_ = proc.Stop(proc.Etcd)
		if err := etcdboot.FormFromOwnKeys(cfg, paths.EtcdData); err != nil {
			pkglog.Errorf("form etcd anew from this member's keys: %v", err)
		}
		_ = proc.Start(proc.Etcd)
	} else {
		_ = os.WriteFile(flagFile, []byte("1"), 0o644)
		_ = proc.Restart(proc.Etcd)
	}
	localEndpoint := fmt.Sprintf("%s://127.0.0.1:%d", cfg.EtcdProtocol(), cfg.EtcdClientPort)
	ec := etcdmgr.New(localEndpoint, sslOpts)
	// Wait for etcd to come up
	etcdReady := false
	for i := 0; i < 30; i++ {
		time.Sleep(2 * time.Second)
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_, err := ec.MemberList(ctx)
		cancel()
		if err == nil {
			pkglog.Infof("etcd is up, formed anew")
			etcdReady = true
			break
		}
	}
	if !etcdReady {
		pkglog.Errorf("etcd formed anew did not become ready; preserving Patroni DCS keys for the next recovery attempt")
		return
	}
	// Preserve durable dynamic configuration but remove all ephemeral Patroni
	// election/health state from the dead epoch.
	prefix := keys.Patroni(cfg.PatroniScope)
	pkglog.Infof("wiping stale Patroni DCS election state")
	for _, key := range []string{"leader", "status", "failsafe", "failover", "sync"} {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = ec.RM(ctx, prefix+"/"+key)
		cancel()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_ = ec.RMRecursive(ctx, prefix+"/members")
	cancel()
	if systemID != "" {
		ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
		if err := ec.Set(ctx, prefix+"/initialize", systemID); err != nil {
			pkglog.Errorf("failed to set recovered PostgreSQL system ID in DCS: %v", err)
		}
		cancel()
	}
	pkglog.Infof("quorum recovery complete — new nodes can now join")
}

// reconcilePostgresCredentials runs once per container lifetime, and only on
// the writable primary. Roles are database state and therefore come from the
// backup; environment secrets are deployment state. Re-applying them after a
// restore lets replicas clone without operator SQL.
func reconcilePostgresCredentials(cfg *config.Config) {
	if files.Exists(paths.CredentialsReconciled) || !files.DirExists(filepath.Join(pgdata.DataDir(), "global")) {
		return
	}
	out, err := pg.LocalBatch(cfg.PostgresPort, "SELECT CASE WHEN pg_is_in_recovery() THEN 'replica' ELSE 'primary' END;\n")
	if err != nil || strings.TrimSpace(string(out)) != "primary" {
		return
	}
	out, err = pg.LocalBatch(cfg.PostgresPort, identity.PostgresCredentialSQL(cfg))
	if err != nil {
		pkglog.Errorf("failed to reconcile PostgreSQL cluster roles after restore: %v (output=%s)", err, strings.TrimSpace(string(out)))
		return
	}
	creationMarker := etcdboot.FirstCreationMarker(pgdata.DataDir())
	if files.Exists(creationMarker) {
		out, err := pg.LocalBatch(cfg.PostgresPort, initialApplicationSQL(cfg))
		if err != nil {
			pkglog.Errorf("first-creation application setup failed: %v (output=%s)", err, strings.TrimSpace(string(out)))
			return
		}
		if err := os.Remove(creationMarker); err != nil {
			pkglog.Errorf("record first-creation application setup: %v", err)
			return
		}
	}
	if err := os.WriteFile(paths.CredentialsReconciled, []byte("ok\n"), 0o600); err != nil {
		pkglog.Warnf("write PostgreSQL credential reconciliation marker: %v", err)
	}
	pkglog.Infof("reconciled postgres and replicator roles from configured credentials")
}

func initialApplicationSQL(cfg *config.Config) string {
	sql := fmt.Sprintf(`
DO $do$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'admin') THEN
    CREATE ROLE admin WITH LOGIN CREATEROLE CREATEDB;
  END IF;
END
$do$;
ALTER ROLE admin WITH PASSWORD %s;
`, pg.Literal(cfg.PostgresSuperuserPassword))
	if cfg.PostgresDB != "" && cfg.PostgresDB != "postgres" {
		sql += fmt.Sprintf("SELECT format('CREATE DATABASE %%I OWNER admin', %s) WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname=%s) \\gexec\n", pg.Literal(cfg.PostgresDB), pg.Literal(cfg.PostgresDB))
	}
	return sql
}

// checkPatroniSystemID repairs only stale DCS metadata toward the pinned identity.
func checkPatroniSystemID(cfg *config.Config, ec *etcdmgr.Client) {
	expected, err := identity.ExpectedSystemID(cfg)
	if identity.AwaitsCopy(cfg, err) {
		return
	}
	if err != nil {
		pkglog.Errorf("system-ID reconciliation blocked: %v", err)
		return
	}
	key := keys.PatroniInitialize(cfg.PatroniScope)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	old, err := ec.Get(ctx, key)
	cancel()
	if err != nil || old == "" || old == expected {
		return
	}
	pc := member.PeerPatroni(cfg)
	defer pc.Close()
	primaries := map[string]string{}
	for _, ip := range member.CandidateIPs(cfg) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		host, port := member.PatroniProbeTarget(cfg, ip)
		client := pc
		if port == cfg.PatroniAPIPort {
			client = patroni.New(cfg.TLSEnabled, port)
		}
		info, err := client.GetInfo(ctx, host)
		if client != pc {
			client.Close()
		}
		if err == nil && info.State == "running" && (info.Role == "primary" || info.Role == "master") {
			primaries[ip] = info.DatabaseSystemIdentifier
		}
		cancel()
	}
	if proxy.SelectPinnedPrimary(expected, primaries) == "" {
		return
	}
	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := ec.CompareAndSwap(ctx, key, old, expected); err != nil {
		pkglog.Warnf("repair pinned initialize identity: %v", err)
	}
	// Conflicting PGDATA is always preserved. Neither a peer's role nor the
	// legacy ALLOW_PG_DATA_WIPE flag authorizes deleting a different database.
}

func (c *cycle) handleEtcdUnreachable() {
	count := 0
	if data, err := os.ReadFile(c.marks.Unavailable); err == nil {
		count, _ = strconv.Atoi(strings.TrimSpace(string(data)))
	}
	count++
	_ = os.WriteFile(c.marks.Unavailable, []byte(strconv.Itoa(count)), 0o644)
	pkglog.Infof("etcd unavailable counter: %d/%d", count, c.cfg.EtcdUnreachableCyclesBeforeRecovery)

	// Check peer evidence to decide action
	reachable, knowUs, dontKnowUs := 0, 0, 0
	for _, ip := range member.CandidateIPs(c.cfg) {
		if ip == c.cfg.MemberAddress {
			continue
		}
		endpoint := fmt.Sprintf("%s://%s:%d", c.cfg.EtcdProtocol(), ip, c.cfg.HostEtcdClientPort)
		ec := etcdmgr.New(endpoint, member.EtcdTLS(c.cfg))
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		members, err := ec.MemberList(ctx)
		cancel()
		if err != nil {
			continue
		}
		reachable++
		if etcdmgr.FindByName(members, c.cfg.MemberName) != nil {
			knowUs++
		} else {
			dontKnowUs++
		}
	}
	pkglog.Infof("peer evidence while etcd unavailable: reachable=%d know_us=%d dont_know_us=%d", reachable, knowUs, dontKnowUs)

	// A restored cluster or total loss of ephemeral etcd commonly leaves no
	// working endpoint. Recover only after the Flux membership is stable and
	// every authenticated identity endpoint agrees on a safe authority. This
	// blocks a new etcd during partitions and ambiguous multi-primary states.
	if count >= c.cfg.EtcdUnreachableCyclesBeforeRecovery && c.stable && c.cfg.RebuildEtcdAroundKeptData && reachable == 0 {
		authority, safe, reason := identity.ConfirmRecoveryAuthorityWithPeers(c.cfg)
		if !safe {
			pkglog.Errorf("AUTOMATIC DEAD-CLUSTER RECOVERY BLOCKED: %s", reason)
		} else if authority.IP == c.cfg.MemberAddress {
			if newClusterHintDue(c.marks.FormEtcdAnewLast, c.newClusterHintEvery) {
				pkglog.Warnf("automatic dead-cluster recovery authorized: %s", reason)
				formEtcdAnew(c.cfg, member.EtcdTLS(c.cfg), authority.SystemID,
					c.marks.FormEtcdAnew, c.marks.FormEtcdAnewLast, c.marks.NoQuorum)
			}
			return
		} else {
			if !member.EtcdRestartCooldownExpired() {
				return
			}
			pkglog.Infof("waiting for recovery authority %s; restarting etcd for identity-checked rejoin", authority.NodeName)
			member.MarkEtcdRestart()
			proc.Restart(proc.Etcd)
			return
		}
	}

	if count >= c.cfg.EtcdUnreachableCyclesBeforeRecovery && reachable > 0 {
		if dontKnowUs > knowUs {
			if !member.EtcdRestartCooldownExpired() {
				return
			}
			pkglog.Warnf("peer membership differs; restarting for identity-checked rejoin without deleting live etcd data")
			member.MarkEtcdRestart()
			proc.Restart(proc.Etcd)
			return
		}
		if knowUs > 0 {
			if !member.EtcdRestartCooldownExpired() {
				pkglog.Infof("peers know us but recent etcd restart — waiting for it to settle")
				return
			}
			pkglog.Infof("peers know us — restarting etcd")
			member.MarkEtcdRestart()
			proc.Restart(proc.Etcd)
			_ = os.WriteFile(c.marks.Unavailable, []byte("0"), 0o644)
			return
		}
	}
}

// updateClusterEnv keeps /etc/cluster_env and patroni.yml in sync with the
// desired IPs so a Patroni restart picks up the right hosts.
func updateClusterEnv(cfg *config.Config, desiredIPs []string) error {
	previousIdentity := cfg.ExpectedSystemID
	// Another process may have authenticated an empty replacement since this
	// daemon started. Never overwrite its learned identity with our old snapshot.
	if err := identity.RestoreReplacementIdentity(cfg, paths.ReplacementIdentity); err != nil {
		return err
	}
	ips, err := identity.DiscoveryIPsAt(cfg, pgdata.DataDir(), desiredIPs)
	if err != nil {
		return err
	}
	newHosts, newInitial := member.BuildEtcdTopology(cfg, ips)
	if newInitial == cfg.EtcdInitialCluster && newHosts == cfg.EtcdHosts && cfg.ExpectedSystemID == previousIdentity {
		return nil
	}
	cfg.EtcdHosts = newHosts
	cfg.EtcdInitialCluster = newInitial
	if err := cfg.WriteClusterEnv(); err != nil {
		return err
	}
	access.UpdatePatroniYAMLMembers(paths.PatroniConfig, cfg.PatroniEtcdHosts,
		access.PatroniRESTAccess(cfg.TLSEnabled && access.RESTClientCertEnforced(), newHosts))
	return nil
}

// recordVoters keeps the present members' addresses for the proxy's majority
// and Patroni's etcd endpoints. The remembered membership serves neither: it
// names every member the cluster ever had.
func recordVoters(cfg *config.Config, members []etcdmgr.Member) {
	ips := member.VoterIPs(members)
	voters, hosts := strings.Join(ips, ","), etcdboot.PatroniEtcdHosts(cfg, ips)
	// The etcd start and a rebuild write the record too.
	if stored, err := member.Load(); err == nil {
		cfg.EtcdVoters, cfg.PatroniEtcdHosts = stored.EtcdVoters, stored.PatroniEtcdHosts
	}
	if voters == cfg.EtcdVoters && hosts == cfg.PatroniEtcdHosts {
		return
	}
	pkglog.Infof("present members: %s; Patroni's etcd endpoints: %s", voters, hosts)
	reload := hosts != cfg.PatroniEtcdHosts
	cfg.EtcdVoters, cfg.PatroniEtcdHosts = voters, hosts
	if err := cfg.WriteClusterEnv(); err != nil {
		pkglog.Warnf("present members: %v", err)
	}
	if reload {
		access.UpdatePatroniYAMLMembers(paths.PatroniConfig, hosts,
			access.PatroniRESTAccess(cfg.TLSEnabled && access.RESTClientCertEnforced(), cfg.EtcdHosts))
	}
}
