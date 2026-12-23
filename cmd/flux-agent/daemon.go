package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
	"github.com/RunOnFlux/flux-pg-cluster/internal/fluxapi"
	"github.com/RunOnFlux/flux-pg-cluster/internal/keys"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
	"github.com/RunOnFlux/flux-pg-cluster/internal/patroni"
	"github.com/RunOnFlux/flux-pg-cluster/internal/pg"
	"github.com/RunOnFlux/flux-pg-cluster/internal/proc"
)

// runDaemon is the agent's loop: every UPDATE_INTERVAL_SECONDS one cycle, which
// keeps the member's etcd, Patroni and PostgreSQL in line with where Flux
// places the app and with what the members agree on.
func runDaemon(args []string) {
	pkglog.Section("CLUSTER UPDATE DAEMON STARTING (Go agent)")
	pkglog.Infof("time: %s", time.Now().Format(time.RFC3339))

	cfg, err := member.Load()
	if err != nil {
		pkglog.Fatalf("cannot load %s: %v", config.ClusterEnvFile, err)
	}
	pkglog.Infof("MY_NAME=%s MY_IP=%s SSL=%v UPDATE_INTERVAL=%ds STABILITY=%d",
		cfg.MyName, cfg.MyIP, cfg.SSLEnabled, cfg.UpdateIntervalSeconds, cfg.DesiredStateStabilityCycles)

	a := &agent{cfg: cfg, flux: fluxapi.New(cfg.FluxAPIURL), marks: containerMarks(),
		forceNewClusterEvery: envIntOr("FNF_COOLDOWN_SECS", 300),
		placement:            &placementState{}, links: &sharedLinks{}, moveInit: &initObservation{}}

	go watchMemberLinks(cfg, a.links)
	go watchOutsideLogins()

	for {
		pkglog.Section(fmt.Sprintf("CLUSTER UPDATE CYCLE - %s", time.Now().Format(time.RFC3339)))
		a.runCycle()
		pkglog.Infof("sleeping for %d seconds", cfg.UpdateIntervalSeconds)
		time.Sleep(time.Duration(cfg.UpdateIntervalSeconds) * time.Second)
	}
}

func envIntOr(key string, def int) int {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return n
}

// pickHealthyEtcdEndpoint tries local then external endpoint via the /health
// HTTP endpoint (200 or 503 both mean the process is up). Returns the first
// reachable endpoint or empty string.
func pickHealthyEtcdEndpoint(cfg *config.Config, local, external string) string {
	for _, ep := range []string{local, external} {
		if etcdHealthReachable(ep, cfg) {
			return ep
		}
	}
	return ""
}

func etcdHealthReachable(endpoint string, cfg *config.Config) bool {
	// Append /health to the endpoint as-is; the port is already correct
	// (EtcdClientPort for local, HostEtcdClientPort for external peers).
	url := strings.TrimRight(endpoint, "/") + "/health"

	code, err := httpStatus(url, etcdClientTLS(cfg), 5*time.Second)
	if err != nil {
		return false
	}
	return code == 200 || code == 503
}

// etcdClientTLS is the TLS configuration for this member's requests to etcd.
func etcdClientTLS(cfg *config.Config) *tls.Config {
	tlsCfg := &tls.Config{InsecureSkipVerify: true} //nolint:gosec
	if cfg.SSLEnabled {
		// etcd has --client-cert-auth; we must present a client certificate or
		// the TLS handshake will be rejected (making the process look "down").
		if cert, err := tls.LoadX509KeyPair(
			paths.EtcdClientCert,
			paths.EtcdClientKey,
		); err == nil {
			tlsCfg.Certificates = []tls.Certificate{cert}
		}
	}
	return tlsCfg
}

// httpStatus does a minimal GET and returns HTTP status code.
func httpStatus(url string, tlsCfg *tls.Config, timeout time.Duration) (int, error) {
	tr := &http.Transport{TLSClientConfig: tlsCfg, TLSHandshakeTimeout: 2 * time.Second}
	defer tr.CloseIdleConnections()
	client := &http.Client{Transport: tr, Timeout: timeout}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	return resp.StatusCode, nil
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

func shouldFNFNow(cooldownFile string, cooldownSecs int) bool {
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
		pkglog.Infof("force-new-cluster cooldown active (%ds/%ds), skipping", elapsed, cooldownSecs)
		return false
	}
	return true
}

func triggerForceNewCluster(cfg *config.Config, sslOpts []string, systemID, flagFile, cooldownFile, noQuorumFile string) {
	if !cfg.DeadClusterRecovery || anyDCSQuorum(cfg) {
		pkglog.Infof("control-plane rebuild cancelled: recovery disabled or quorum has returned")
		return
	}

	pkglog.Section("QUORUM RECOVERY: TRIGGERING FORCE-NEW-CLUSTER")
	_ = os.WriteFile(flagFile, []byte("1"), 0o644)
	_ = os.WriteFile(cooldownFile, []byte(strconv.FormatInt(time.Now().Unix(), 10)), 0o644)
	_ = os.WriteFile(noQuorumFile, []byte("0"), 0o644)
	proc.Restart(proc.Etcd)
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
			pkglog.Infof("etcd is up after force-new-cluster restart")
			etcdReady = true
			break
		}
	}
	if !etcdReady {
		pkglog.Errorf("force-new-cluster restart did not become ready; preserving Patroni DCS keys for the next recovery attempt")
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

// mergePatroniRecoveryConfig repairs settings that are otherwise applied only
// by Patroni's first bootstrap. A physical restore preserves PGDATA but may be
// paired with an older or incomplete DCS snapshot, so these invariants must be
// continuously reconciled.
//
// The settings a cluster has one value of are the spec's (cluster_settings.go).
// specs is how the members' compare: where they differ nothing is written, and
// what an earlier image left to the cluster's creation needs every member's
// agreement.
func mergePatroniRecoveryConfig(raw string, cfg *config.Config, specs agreement) (string, bool, error) {
	root := map[string]interface{}{}
	if strings.TrimSpace(raw) != "" {
		if err := json.Unmarshal([]byte(raw), &root); err != nil {
			return "", false, fmt.Errorf("decode Patroni DCS config: %w", err)
		}
	}
	before, err := json.Marshal(root)
	if err != nil {
		return "", false, fmt.Errorf("encode original Patroni DCS config: %w", err)
	}

	setDefault := func(key string, value interface{}) {
		if _, ok := root[key]; !ok {
			root[key] = value
		}
	}
	set := func(key string, value interface{}) { root[key] = value }
	agreed, undisputed := setDefault, setDefault
	if specs == specsAgree {
		agreed = set
	}
	if specs != specsDiffer {
		undisputed = set
	}
	timers := agreed
	if problem := timersProblem(cfg); problem != "" {
		pkglog.Warnf("the spec's Patroni timers are not applied: %s", problem)
		timers = setDefault
	}
	timers("ttl", cfg.PatroniTTL)
	timers("loop_wait", cfg.PatroniLoopWait)
	timers("retry_timeout", cfg.PatroniRetryTimeout)
	// Patroni requires loop_wait + 2*retry_timeout <= ttl and otherwise cuts
	// loop_wait to 1 s; timers that break the rule take the spec's.
	if !patroniTimersValid(root["ttl"], root["loop_wait"], root["retry_timeout"]) && timersProblem(cfg) == "" {
		root["ttl"], root["loop_wait"], root["retry_timeout"] = cfg.PatroniTTL, cfg.PatroniLoopWait, cfg.PatroniRetryTimeout
	}
	agreed("maximum_lag_on_failover", cfg.PatroniMaxLag)
	agreed("failsafe_mode", cfg.PatroniFailsafeMode)
	agreed("primary_stop_timeout", cfg.PatroniMasterStopTimeout)
	// A cluster created under another replication mode, or by an earlier image,
	// is moved to the spec's by the first member that runs it.
	undisputed("synchronous_mode", cfg.PatroniSynchronousModeValue())
	undisputed("synchronous_mode_strict", cfg.PatroniSynchronousModeStrict)
	undisputed("synchronous_node_count", synchronousNodeCount(cfg))
	// How long a crash recovery may run before failover.
	undisputed("primary_start_timeout", cfg.PatroniMasterStartTimeout)

	postgresql, ok := root["postgresql"].(map[string]interface{})
	if !ok {
		postgresql = map[string]interface{}{}
		root["postgresql"] = postgresql
	}
	postgresql["use_pg_rewind"] = true
	if _, ok := postgresql["use_slots"]; !ok || specs != specsDiffer {
		postgresql["use_slots"] = cfg.PatroniUseSlots
	}
	params, ok := postgresql["parameters"].(map[string]interface{})
	if !ok {
		params = map[string]interface{}{}
		postgresql["parameters"] = params
	}
	if _, ok := params["wal_keep_size"]; !ok {
		params["wal_keep_size"] = "1GB"
	}
	if _, ok := params["max_slot_wal_keep_size"]; !ok {
		params["max_slot_wal_keep_size"] = "2GB"
	}
	if _, ok := params["archive_mode"]; !ok {
		params["archive_mode"] = "always"
	}
	if _, ok := params["archive_command"]; !ok {
		params["archive_command"] = "/app/flux-agent wal-archive %p %f"
	}
	if _, ok := params["password_encryption"]; !ok {
		params["password_encryption"] = passwordEncryption
	}
	if existing := hbaOf(root); lacksRules(existing, cfg.SSLEnabled) {
		postgresql["pg_hba"] = placeRules(existing, initialRules(cfg, pgDataDir()))
	}

	encoded, err := json.Marshal(root)
	if err != nil {
		return "", false, fmt.Errorf("encode Patroni DCS config: %w", err)
	}
	if string(before) == string(encoded) {
		return raw, false, nil
	}
	return string(encoded), true, nil
}

func reconcilePatroniDCSConfig(cfg *config.Config, ec patroniConfigStore, specs agreement) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	written, err := updatePatroniConfig(ctx, ec, keys.PatroniConfig(cfg.PatroniScope), func(raw string) (string, bool, error) {
		if strings.TrimSpace(raw) == "" {
			// Patroni writes /config from its bootstrap and dynamic settings; one
			// built here would carry no PostgreSQL parameters, and Patroni would
			// apply its defaults to every member.
			return "", false, nil
		}
		merged, changed, err := mergePatroniRecoveryConfig(raw, cfg, specs)
		if err != nil {
			return "", false, fmt.Errorf("Patroni DCS recovery reconciliation blocked: %w", err)
		}
		return merged, changed, nil
	})
	if err != nil {
		pkglog.Warnf("reconcile Patroni DCS config: %v", err)
		return
	}
	if written {
		pkglog.Infof("reconciled Patroni's configuration with the spec")
	}
}

// reconcilePostgresCredentials runs once per container lifetime, and only on
// the writable primary. Roles are database state and therefore come from the
// backup; environment secrets are deployment state. Re-applying them after a
// restore lets replicas clone without operator SQL.
func reconcilePostgresCredentials(cfg *config.Config) {
	if files.Exists(paths.CredentialsReconciled) || !files.DirExists(filepath.Join(pgDataDir(), "global")) {
		return
	}
	out, err := pg.LocalBatch(cfg.PostgresPort, "SELECT CASE WHEN pg_is_in_recovery() THEN 'replica' ELSE 'primary' END;\n")
	if err != nil || strings.TrimSpace(string(out)) != "primary" {
		return
	}
	out, err = pg.LocalBatch(cfg.PostgresPort, postgresCredentialSQL(cfg))
	if err != nil {
		pkglog.Errorf("failed to reconcile PostgreSQL cluster roles after restore: %v (output=%s)", err, strings.TrimSpace(string(out)))
		return
	}
	creationMarker := firstCreationMarker(pgDataDir())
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
	expected, err := expectedSystemID(cfg)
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
	for _, ip := range candidateIPs(cfg) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		host, port := patroniProbeTarget(cfg, ip)
		client := pc
		if port == cfg.PatroniAPIPort {
			client = patroni.New(cfg.SSLEnabled, port)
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
	if selectPinnedPrimary(expected, primaries) == "" {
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

// readLocalPGControlData reads durable PostgreSQL identity and recovery
// progress, and the binaries of its version, without starting PostgreSQL. This remains available while etcd and
// Patroni are down during control-plane recovery.
func readLocalPGControlData() (control pg.Control, binDir string, err error) {
	binDir, err = discoverPostgresBinDir()
	if err != nil {
		return control, "", err
	}
	control, err = pg.ReadControl(binDir, pgDataDir())
	if err != nil {
		return control, "", err
	}
	if control.SystemID == "" {
		return control, "", fmt.Errorf("system identifier not found in pg_controldata output")
	}
	return control, binDir, nil
}

// readLocalPGSystemID reads the PostgreSQL system identifier from pg_controldata.
func readLocalPGSystemID() (string, error) {
	control, _, err := readLocalPGControlData()
	if err != nil {
		return "", err
	}
	return control.SystemID, nil
}

func membersIPs(members []etcdmgr.Member, clientPort int) []string {
	var out []string
	for _, m := range members {
		if m.ClientURLs == "" {
			continue
		}
		ip := extractHostFromURL(m.ClientURLs)
		if ip != "" {
			out = append(out, ip)
		}
	}
	return out
}

func (c *cycle) handleEtcdUnreachable() {
	count := 0
	if data, err := os.ReadFile(c.marks.Unavailable); err == nil {
		count, _ = strconv.Atoi(strings.TrimSpace(string(data)))
	}
	count++
	_ = os.WriteFile(c.marks.Unavailable, []byte(strconv.Itoa(count)), 0o644)
	pkglog.Infof("etcd unavailable counter: %d/%d", count, c.cfg.EtcdUnavailableRecoveryCycles)

	// Check peer evidence to decide action
	reachable, knowUs, dontKnowUs := 0, 0, 0
	for _, ip := range candidateIPs(c.cfg) {
		if ip == c.cfg.MyIP {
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
		if etcdmgr.FindByName(members, c.cfg.MyName) != nil {
			knowUs++
		} else {
			dontKnowUs++
		}
	}
	pkglog.Infof("peer evidence while etcd unavailable: reachable=%d know_us=%d dont_know_us=%d", reachable, knowUs, dontKnowUs)

	// A restored cluster or total loss of ephemeral etcd commonly leaves no
	// working endpoint. Recover only after the Flux membership is stable and
	// every authenticated identity endpoint agrees on a safe authority. This
	// blocks force-new during partitions and ambiguous multi-primary states.
	if count >= c.cfg.EtcdUnavailableRecoveryCycles && c.stable && c.cfg.DeadClusterRecovery && reachable == 0 {
		authority, safe, reason := confirmRecoveryAuthorityWithPeers(c.cfg)
		if !safe {
			pkglog.Errorf("AUTOMATIC DEAD-CLUSTER RECOVERY BLOCKED: %s", reason)
		} else if authority.IP == c.cfg.MyIP {
			if shouldFNFNow(c.marks.ForceNewClusterLast, c.forceNewClusterEvery) {
				pkglog.Warnf("automatic dead-cluster recovery authorized: %s", reason)
				triggerForceNewCluster(c.cfg, member.EtcdTLS(c.cfg), authority.SystemID,
					c.marks.ForceNewCluster, c.marks.ForceNewClusterLast, c.marks.NoQuorum)
			}
			return
		} else {
			if !etcdRestartCooldownExpired() {
				return
			}
			pkglog.Infof("waiting for recovery authority %s; restarting etcd for identity-checked rejoin", authority.NodeName)
			markEtcdRestart()
			proc.Restart(proc.Etcd)
			return
		}
	}

	if count >= c.cfg.EtcdUnavailableRecoveryCycles && reachable > 0 {
		if dontKnowUs > knowUs {
			if !etcdRestartCooldownExpired() {
				return
			}
			pkglog.Warnf("peer membership differs; restarting for identity-checked rejoin without deleting live etcd data")
			markEtcdRestart()
			proc.Restart(proc.Etcd)
			return
		}
		if knowUs > 0 {
			if !etcdRestartCooldownExpired() {
				pkglog.Infof("peers know us but recent etcd restart — waiting for it to settle")
				return
			}
			pkglog.Infof("peers know us — restarting etcd")
			markEtcdRestart()
			proc.Restart(proc.Etcd)
			_ = os.WriteFile(c.marks.Unavailable, []byte("0"), 0o644)
			return
		}
	}
}

const etcdRestartCooldownSecs = 90

func etcdRestartCooldownExpired() bool {
	data, err := os.ReadFile(paths.EtcdLastRestart)
	if err != nil {
		return true
	}
	t, err := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
	if err != nil {
		return true
	}
	return time.Now().Unix()-t > etcdRestartCooldownSecs
}

func markEtcdRestart() {
	_ = os.WriteFile(paths.EtcdLastRestart, []byte(strconv.FormatInt(time.Now().Unix(), 10)), 0o644)
}

// updateClusterEnv keeps /etc/cluster_env and patroni.yml in sync with the
// desired IPs so a Patroni restart picks up the right hosts.
func updateClusterEnv(cfg *config.Config, desiredIPs []string) error {
	previousIdentity := cfg.ExpectedSystemID
	// Another process may have authenticated an empty replacement since this
	// daemon started. Never overwrite its learned identity with our old snapshot.
	if err := restoreReplacementIdentity(cfg, paths.ReplacementIdentity); err != nil {
		return err
	}
	ips, err := discoveryIPsAt(cfg, pgDataDir(), desiredIPs)
	if err != nil {
		return err
	}
	newHosts, newInitial := buildEtcdTopology(cfg, ips)
	if newInitial == cfg.EtcdInitialCluster && newHosts == cfg.EtcdHosts && cfg.ExpectedSystemID == previousIdentity {
		return nil
	}
	cfg.EtcdHosts = newHosts
	cfg.EtcdInitialCluster = newInitial
	if err := cfg.WriteClusterEnv(); err != nil {
		return err
	}
	updatePatroniYAMLMembers(paths.PatroniConfig, cfg.PatroniEtcdHosts,
		patroniRESTAccess(cfg.SSLEnabled && restClientCertEnforced(), newHosts))
	return nil
}

// recordVoters keeps the present members' addresses for the proxy's majority
// and Patroni's etcd endpoints. The remembered membership serves neither: it
// names every member the cluster ever had.
func recordVoters(cfg *config.Config, members []etcdmgr.Member) {
	ips := voterIPs(members)
	voters, hosts := strings.Join(ips, ","), patroniEtcdHosts(cfg, ips)
	writeVoterRecord(paths.EtcdVoters, ips)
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
		updatePatroniYAMLMembers(paths.PatroniConfig, hosts,
			patroniRESTAccess(cfg.SSLEnabled && restClientCertEnforced(), cfg.EtcdHosts))
	}
}

// presentMembers are the members a majority is counted of: etcd's voters, or
// every remembered one until the agent has seen etcd with write quorum.
func presentMembers(cfg *config.Config) []string {
	if voters := config.List(cfg.EtcdVoters); len(voters) > 0 {
		return voters
	}
	return candidateIPs(cfg)
}

// voterIPs are the addresses of the started voting members: a learner serves
// neither linearizable reads nor leases.
func voterIPs(members []etcdmgr.Member) []string {
	var ips []string
	for _, m := range members {
		if ip := extractHostFromURL(m.ClientURLs); ip != "" && !m.IsLearner && !m.Unstarted {
			ips = append(ips, ip)
		}
	}
	sort.Strings(ips)
	return ips
}

// patroniAPIAllowlist is the REST API allowlist: this member's agent and every
// member in etcdHosts (comma-separated host:port), as a YAML flow sequence.
func patroniAPIAllowlist(etcdHosts string) string {
	seen := map[string]bool{"127.0.0.1": true}
	quoted := []string{"'127.0.0.1'"}
	for _, entry := range config.List(etcdHosts) {
		host, _, err := net.SplitHostPort(entry)
		if err != nil || net.ParseIP(host) == nil || seen[host] {
			continue
		}
		seen[host] = true
		quoted = append(quoted, "'"+host+"'")
	}
	return "[" + strings.Join(quoted, ", ") + "]"
}

// updatePatroniYAMLMembers rewrites Patroni's etcd hosts and REST API access
// and has Patroni reload them.
func updatePatroniYAMLMembers(path, hosts string, access restAccess) {
	data, err := os.ReadFile(path)
	if err != nil {
		return
	}
	out := []string{}
	for _, line := range strings.Split(string(data), "\n") {
		switch {
		case strings.HasPrefix(strings.TrimSpace(line), "hosts:"):
			out = append(out, "  hosts: "+hosts)
		case strings.HasPrefix(strings.TrimSpace(line), "allowlist:"):
			out = append(out, "  allowlist: "+access.Allowlist)
		case strings.HasPrefix(strings.TrimSpace(line), "allowlist_include_members:"):
			out = append(out, "  allowlist_include_members: "+access.IncludeMembers)
		case strings.HasPrefix(strings.TrimSpace(line), "verify_client:"):
			out = append(out, "  verify_client: "+access.VerifyClient)
		default:
			out = append(out, line)
		}
	}
	_ = os.WriteFile(path, []byte(strings.Join(out, "\n")), 0o644)
	reloadPatroni()
}

// reloadPatroni has supervisord signal Patroni to reload its configuration.
func reloadPatroni() {
	proc.Signal("HUP", proc.Patroni)
}

// patroniTimersValid reports whether ttl, loop_wait and retry_timeout (JSON
// numbers or ints) keep Patroni's rule loop_wait + 2*retry_timeout <= ttl.
func patroniTimersValid(ttl, loopWait, retryTimeout any) bool {
	num := func(v any) (float64, bool) {
		switch n := v.(type) {
		case int:
			return float64(n), true
		case float64:
			return n, true
		}
		return 0, false
	}
	t, ok1 := num(ttl)
	l, ok2 := num(loopWait)
	r, ok3 := num(retryTimeout)
	return ok1 && ok2 && ok3 && l+2*r <= t
}

// applyDCSConfigThroughPeers reconciles Patroni's DCS config through the
// other members' etcd as this member starts, before its own etcd and Patroni
// run. Members already running then take the spec's replication mode within
// a loop: the first member of a release rolled onto an asynchronous cluster
// moves every member to quorum commit, so no member still running the earlier
// release acknowledges a write no replica holds while the rest are replaced.
func applyDCSConfigThroughPeers(cfg *config.Config) {
	for _, hostPort := range config.List(cfg.EtcdHosts) {
		host, _, err := net.SplitHostPort(hostPort)
		if err != nil || host == cfg.MyIP {
			continue
		}
		ec := etcdmgr.New(fmt.Sprintf("%s://%s", cfg.EtcdProtocol(), hostPort), member.EtcdTLS(cfg))
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		specs, err := memberSpecs(ctx, cfg, ec)
		if err != nil {
			cancel()
			pkglog.Warnf("the members' settings through %s: %v", hostPort, err)
			continue
		}
		if specs == specsAgree {
			specs = specsUnknown // this member has not advertised its own: the others' reconcile decides
		}
		written, err := updatePatroniConfig(ctx, ec, keys.PatroniConfig(cfg.PatroniScope), func(raw string) (string, bool, error) {
			if strings.TrimSpace(raw) == "" {
				return "", false, nil // no cluster config yet: Patroni writes it at bootstrap
			}
			return mergePatroniRecoveryConfig(raw, cfg, specs)
		})
		cancel()
		if err != nil {
			pkglog.Warnf("Patroni DCS config through %s: %v", hostPort, err)
			continue
		}
		if !written {
			return
		}
		pkglog.Infof("applied this release's Patroni DCS config through %s", hostPort)
		return
	}
}
