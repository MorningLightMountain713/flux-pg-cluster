package main

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
	"github.com/RunOnFlux/flux-pg-cluster/internal/patroni"
)

func TestEmptyDCSRecoveryHintBypassesPeerDiscoveryAfterRevalidation(t *testing.T) {
	cfg := recoveryTestConfig()
	flagFile := filepath.Join(t.TempDir(), "force-new-cluster")
	if err := os.WriteFile(flagFile, []byte("1"), 0o600); err != nil {
		t.Fatal(err)
	}
	calls := 0
	state, hinted := consumeEmptyDCSRecoveryHint(cfg, "/var/lib/etcd", flagFile,
		func(gotCfg *config.Config, dataDir string) string {
			calls++
			if gotCfg != cfg || dataDir != "/var/lib/etcd" {
				t.Fatalf("unexpected recovery decision inputs: cfg=%p dataDir=%s", gotCfg, dataDir)
			}
			return "new"
		})
	if !hinted || state != "new" || calls != 1 {
		t.Fatalf("hinted=%v state=%q calls=%d, want true/new/1", hinted, state, calls)
	}
	if files.Exists(flagFile) {
		t.Fatal("empty-DCS recovery hint must be consumed before bootstrap")
	}
}

func TestRejectedEmptyDCSRecoveryHintIsOneShot(t *testing.T) {
	cfg := recoveryTestConfig()
	flagFile := filepath.Join(t.TempDir(), "force-new-cluster")
	if err := os.WriteFile(flagFile, []byte("1"), 0o600); err != nil {
		t.Fatal(err)
	}
	state, hinted := consumeEmptyDCSRecoveryHint(cfg, "/var/lib/etcd", flagFile,
		func(*config.Config, string) string { return "" })
	if !hinted || state != "" {
		t.Fatalf("hinted=%v state=%q, want true/empty", hinted, state)
	}
	if files.Exists(flagFile) {
		t.Fatal("rejected hint must not survive and later force a recovered cluster")
	}
}

func TestConfigureSingleMemberBootstrapUsesSelectedAuthority(t *testing.T) {
	cfg := recoveryTestConfig()
	configureSingleMemberBootstrap(cfg)
	want := "node-192-0-2-11=https://192.0.2.11:12380"
	if cfg.EtcdInitialCluster != want {
		t.Fatalf("single-member topology = %q, want %q", cfg.EtcdInitialCluster, want)
	}
}

func TestJoinDiscoveryReloadsTopologyOnEveryAttempt(t *testing.T) {
	cfg := recoveryTestConfig()
	cfg.EtcdInitialCluster = "node-192-0-2-11=https://192.0.2.11:12380"
	cfg.EtcdJoinRetryDelaySeconds = 0

	loads := 0
	_, _, err := tryJoinExistingWithLoader(cfg, nil, nil, false, 3, func(cfg *config.Config) error {
		loads++
		// Keep this as a self-only view so the test performs no network I/O. The
		// important regression is that an initially empty peer list no longer
		// returns before loading, and that all retry attempts refresh the input.
		cfg.EtcdInitialCluster = "node-192-0-2-11=https://192.0.2.11:12380"
		return nil
	})
	if err == nil {
		t.Fatal("empty peer topology should still report no reachable peers")
	}
	if loads != 3 {
		t.Fatalf("cluster_env reloads = %d, want one for each of 3 attempts", loads)
	}
}

func TestJoinDiscoveryRetriesWhenReloadFailsWithNoTopology(t *testing.T) {
	cfg := recoveryTestConfig()
	cfg.EtcdJoinRetryDelaySeconds = 0

	loads := 0
	_, _, err := tryJoinExistingWithLoader(cfg, nil, nil, false, 2, func(*config.Config) error {
		loads++
		return errors.New("temporary read failure")
	})
	if err == nil {
		t.Fatal("unreachable fallback peers should report no reachable peers")
	}
	if loads != 2 {
		t.Fatalf("cluster_env reloads = %d, want 2", loads)
	}
}

func TestBootstrapRetryDelayOutlivesSupervisorStartupWindow(t *testing.T) {
	if got := bootstrapRetryDelay(0); got != 2*time.Second {
		t.Fatalf("minimum retry delay = %s, want 2s", got)
	}
	if got := bootstrapRetryDelay(10); got != 10*time.Second {
		t.Fatalf("configured retry delay = %s, want 10s", got)
	}
}

func recoveryTestConfig() *config.Config {
	return &config.Config{
		AppName:                     "postgres-cluster",
		PatroniScope:                "postgres-cluster",
		MyName:                      "node-192-0-2-11",
		MyIP:                        "192.0.2.11",
		SSLEnabled:                  true,
		HostEtcdClientPort:          12379,
		HostEtcdPeerPort:            12380,
		EtcdClientPort:              2379,
		EtcdInitialCluster:          "node-192-0-2-10=https://192.0.2.10:12380,node-192-0-2-11=https://192.0.2.11:12380,node-192-0-2-12=https://192.0.2.12:12380",
		PatroniTTL:                  30,
		PatroniLoopWait:             10,
		PatroniRetryTimeout:         30,
		PatroniMaxLag:               33554432,
		PostgresSuperuserPassword:   "super'secret",
		PostgresReplicationPassword: "repl'secret",
	}
}

func recoveryIdentity(cfg *config.Config, ip string, empty bool, systemID string) nodeIdentity {
	return nodeIdentity{
		AppName:                  cfg.AppName,
		PatroniScope:             cfg.PatroniScope,
		NodeName:                 nodeNameFromIP(ip),
		PGDataEmpty:              empty,
		PostgresSystemIdentifier: systemID,
		EtcdDataEmpty:            empty,
		MembershipView:           membershipNames(cfg.EtcdInitialCluster),
	}
}

func TestRecoveryAuthorityAllowsOnlySoleDataNode(t *testing.T) {
	cfg := recoveryTestConfig()
	local := recoveryIdentity(cfg, cfg.MyIP, true, "")
	results := []peerIdentityResult{
		{IP: "192.0.2.10", Identity: recoveryIdentity(cfg, "192.0.2.10", true, "")},
		{IP: "192.0.2.12", Identity: recoveryIdentity(cfg, "192.0.2.12", false, "7658016226426196166")},
	}

	authority, ok, reason := evaluateRecoveryAuthority(cfg, local, results)
	if !ok {
		t.Fatalf("expected safe recovery authority: %s", reason)
	}
	if authority.IP != "192.0.2.12" || authority.SystemID != "7658016226426196166" {
		t.Fatalf("unexpected authority: %#v", authority)
	}
}

func TestNonCandidateCanOnlyEvaluateDataBearingRecovery(t *testing.T) {
	if !mayEvaluateBootstrap(false, true, true) {
		t.Fatal("a non-deterministic node with restored PGDATA must be allowed to prove recovery authority")
	}
	if mayEvaluateBootstrap(false, true, false) {
		t.Fatal("a fresh non-candidate must not reach bootstrap")
	}
	if mayEvaluateBootstrap(false, false, true) {
		t.Fatal("a non-candidate must not bypass disabled dead-cluster recovery")
	}
	if !mayEvaluateBootstrap(true, false, false) {
		t.Fatal("the deterministic candidate must still be able to evaluate fresh bootstrap")
	}
}

func TestRecoveryAuthorityAllowsUniqueDurablePrimaryAfterTotalDCSLoss(t *testing.T) {
	cfg := recoveryTestConfig()
	local := recoveryDataIdentity(cfg, cfg.MyIP, "same-system-id", "replica", true)
	primary := recoveryDataIdentity(cfg, "192.0.2.10", "same-system-id", "primary", true)
	replica := recoveryDataIdentity(cfg, "192.0.2.12", "same-system-id", "replica", true)
	results := []peerIdentityResult{
		{IP: "192.0.2.10", Identity: primary},
		{IP: "192.0.2.12", Identity: replica},
	}

	authority, ok, reason := evaluateRecoveryAuthority(cfg, local, results)
	if !ok {
		t.Fatalf("expected safe total-DCS-loss recovery: %s", reason)
	}
	if authority.IP != "192.0.2.10" || authority.SystemID != "same-system-id" {
		t.Fatalf("unexpected authority: %#v", authority)
	}
}

func TestRecoveryAuthorityBlocksMultipleDurablePrimaries(t *testing.T) {
	cfg := recoveryTestConfig()
	local := recoveryDataIdentity(cfg, cfg.MyIP, "same-system-id", "primary", true)
	results := []peerIdentityResult{
		{IP: "192.0.2.10", Identity: recoveryDataIdentity(cfg, "192.0.2.10", "same-system-id", "primary", true)},
		{IP: "192.0.2.12", Identity: recoveryDataIdentity(cfg, "192.0.2.12", "same-system-id", "replica", true)},
	}
	if _, ok, _ := evaluateRecoveryAuthority(cfg, local, results); ok {
		t.Fatal("multiple durable primary candidates must block automatic recovery")
	}
}

func TestRecoveryAuthorityBlocksMismatchedSystemIDs(t *testing.T) {
	cfg := recoveryTestConfig()
	local := recoveryDataIdentity(cfg, cfg.MyIP, "system-a", "primary", true)
	results := []peerIdentityResult{
		{IP: "192.0.2.10", Identity: recoveryDataIdentity(cfg, "192.0.2.10", "system-a", "replica", true)},
		{IP: "192.0.2.12", Identity: recoveryDataIdentity(cfg, "192.0.2.12", "system-b", "replica", true)},
	}
	if _, ok, _ := evaluateRecoveryAuthority(cfg, local, results); ok {
		t.Fatal("mismatched PostgreSQL system IDs must block automatic recovery")
	}
}

func TestRecoveryAuthorityBlocksMultipleCopiesWithRetainedEtcd(t *testing.T) {
	cfg := recoveryTestConfig()
	local := recoveryDataIdentity(cfg, cfg.MyIP, "same-system-id", "primary", true)
	results := []peerIdentityResult{
		{IP: "192.0.2.10", Identity: recoveryDataIdentity(cfg, "192.0.2.10", "same-system-id", "replica", false)},
		{IP: "192.0.2.12", Identity: recoveryDataIdentity(cfg, "192.0.2.12", "same-system-id", "replica", true)},
	}
	if _, ok, _ := evaluateRecoveryAuthority(cfg, local, results); ok {
		t.Fatal("retained etcd state must block multi-copy total-DCS-loss recovery")
	}
}

func TestRecoveryAuthorityBlocksAmbiguousDurableRole(t *testing.T) {
	cfg := recoveryTestConfig()
	local := recoveryDataIdentity(cfg, cfg.MyIP, "same-system-id", "primary", true)
	results := []peerIdentityResult{
		{IP: "192.0.2.10", Identity: recoveryDataIdentity(cfg, "192.0.2.10", "same-system-id", "replica", true)},
		{IP: "192.0.2.12", Identity: recoveryDataIdentity(cfg, "192.0.2.12", "same-system-id", "", true)},
	}
	if _, ok, _ := evaluateRecoveryAuthority(cfg, local, results); ok {
		t.Fatal("a missing durable role must block multi-copy recovery")
	}
}

func TestRecoveryAuthoritySelectsMostAdvancedReplicaWhenPrimaryIsGone(t *testing.T) {
	cfg := recoveryTestConfig()
	local := recoveryReplicaIdentity(cfg, cfg.MyIP, "same-system-id", 7, "0/500")
	results := []peerIdentityResult{
		{IP: "192.0.2.10", Identity: recoveryReplicaIdentity(cfg, "192.0.2.10", "same-system-id", 7, "0/700")},
		{IP: "192.0.2.12", Identity: recoveryReplicaIdentity(cfg, "192.0.2.12", "same-system-id", 7, "0/600")},
	}
	authority, ok, reason := evaluateRecoveryAuthority(cfg, local, results)
	if !ok {
		t.Fatalf("expected replica recovery authority: %s", reason)
	}
	if authority.IP != "192.0.2.10" {
		t.Fatalf("authority IP = %s, want most advanced replica 192.0.2.10", authority.IP)
	}
}

func TestRecoveryAuthorityUsesDeterministicNameForReplicaPositionTie(t *testing.T) {
	cfg := recoveryTestConfig()
	local := recoveryReplicaIdentity(cfg, cfg.MyIP, "same-system-id", 7, "0/700")
	results := []peerIdentityResult{
		{IP: "192.0.2.10", Identity: recoveryReplicaIdentity(cfg, "192.0.2.10", "same-system-id", 7, "0/700")},
		{IP: "192.0.2.12", Identity: recoveryReplicaIdentity(cfg, "192.0.2.12", "same-system-id", 7, "0/700")},
	}
	authority, ok, reason := evaluateRecoveryAuthority(cfg, local, results)
	if !ok {
		t.Fatalf("expected deterministic tied replica authority: %s", reason)
	}
	if authority.NodeName != "node-192-0-2-10" {
		t.Fatalf("authority = %s, want lexicographically smallest node name", authority.NodeName)
	}
}

func TestRecoveryAuthorityBlocksReplicaWithoutWALPosition(t *testing.T) {
	cfg := recoveryTestConfig()
	local := recoveryReplicaIdentity(cfg, cfg.MyIP, "same-system-id", 7, "0/700")
	results := []peerIdentityResult{
		{IP: "192.0.2.10", Identity: recoveryReplicaIdentity(cfg, "192.0.2.10", "same-system-id", 7, "")},
		{IP: "192.0.2.12", Identity: recoveryReplicaIdentity(cfg, "192.0.2.12", "same-system-id", 7, "0/800")},
	}
	if _, ok, _ := evaluateRecoveryAuthority(cfg, local, results); ok {
		t.Fatal("a replica without durable WAL progress must block automatic recovery")
	}
}

func recoveryDataIdentity(cfg *config.Config, ip, systemID, role string, etcdEmpty bool) nodeIdentity {
	identity := recoveryIdentity(cfg, ip, false, systemID)
	identity.PostgresDurableRole = role
	identity.EtcdDataEmpty = etcdEmpty
	identity.PostgresTimeline, identity.PostgresWALPosition = 7, "0/500"
	return identity
}

func recoveryReplicaIdentity(cfg *config.Config, ip, systemID string, timeline uint64, lsn string) nodeIdentity {
	identity := recoveryDataIdentity(cfg, ip, systemID, "replica", true)
	identity.PostgresTimeline = timeline
	identity.PostgresWALPosition = lsn
	return identity
}

func TestPostgresControlDataSelectsGreatestDurablePosition(t *testing.T) {
	control := parsePostgresControlData(`
Database system identifier:           7673588256370979449
Database cluster state:               shut down in recovery
Latest checkpoint location:           0/500
Latest checkpoint's TimeLineID:       7
Minimum recovery ending location:     0/900
Min recovery ending loc's timeline:   7
`)
	if control.SystemID != "7673588256370979449" || control.State != "shut down in recovery" {
		t.Fatalf("unexpected control data: %#v", control)
	}
	position, err := control.recoveryPosition()
	if err != nil {
		t.Fatal(err)
	}
	if position.Timeline != 7 || formatPostgresLSN(position.LSN) != "0/900" {
		t.Fatalf("recovery position = %#v, want timeline 7 LSN 0/900", position)
	}
}

func TestPostgresLSNRoundTrip(t *testing.T) {
	parsed, err := parsePostgresLSN("16/B374D848")
	if err != nil {
		t.Fatal(err)
	}
	if got := formatPostgresLSN(parsed); got != "16/B374D848" {
		t.Fatalf("formatted LSN = %s", got)
	}
}

func TestRecoveryAuthorityBlocksUnreachableOrInconsistentPeer(t *testing.T) {
	cfg := recoveryTestConfig()
	local := recoveryIdentity(cfg, cfg.MyIP, true, "")
	results := []peerIdentityResult{
		{IP: "192.0.2.10", Err: errTestUnreachable{}},
		{IP: "192.0.2.12", Identity: recoveryIdentity(cfg, "192.0.2.12", false, "7658016226426196166")},
	}
	if _, ok, _ := evaluateRecoveryAuthority(cfg, local, results); ok {
		t.Fatal("an unreachable peer must block recovery")
	}

	results[0] = peerIdentityResult{IP: "192.0.2.10", Identity: recoveryIdentity(cfg, "192.0.2.10", true, "")}
	results[0].Identity.MembershipView = []string{"node-192-0-2-10"}
	if _, ok, _ := evaluateRecoveryAuthority(cfg, local, results); ok {
		t.Fatal("a conflicting membership view must block recovery")
	}
}

type errTestUnreachable struct{}

func (errTestUnreachable) Error() string { return "unreachable" }

func TestEtcdTopologyUsesLoopbackOnlyForPatroniSelf(t *testing.T) {
	cfg := recoveryTestConfig()
	ips := []string{"192.0.2.10", "192.0.2.11", "192.0.2.12"}
	publicHosts, initial := buildEtcdTopology(cfg, ips)
	patroniHosts := patroniEtcdHosts(cfg, ips)

	if publicHosts != "192.0.2.10:12379,192.0.2.11:12379,192.0.2.12:12379" {
		t.Fatalf("unexpected public hosts: %s", publicHosts)
	}
	if patroniHosts != "127.0.0.1:2379,192.0.2.12:12379,192.0.2.10:12379" {
		t.Fatalf("unexpected Patroni hosts: %s", patroniHosts)
	}
	if !strings.Contains(initial, "node-192-0-2-11=https://192.0.2.11:12380") {
		t.Fatalf("etcd peer advertisement must remain public: %s", initial)
	}
}

func TestPatroniEtcdHostsAreItsOwnAndTwoOthers(t *testing.T) {
	cfg := recoveryTestConfig()
	for _, c := range []struct {
		me   string
		ips  []string
		want string
	}{
		{"192.0.2.11", []string{"192.0.2.11"}, "127.0.0.1:2379"},
		{"192.0.2.11", []string{"192.0.2.10", "192.0.2.11"}, "127.0.0.1:2379,192.0.2.10:12379"},
		{"192.0.2.12", []string{"192.0.2.12", "192.0.2.10", "192.0.2.11"}, "127.0.0.1:2379,192.0.2.10:12379,192.0.2.11:12379"},
		{"192.0.2.13", []string{"192.0.2.10", "192.0.2.11", "192.0.2.12", "192.0.2.13", "192.0.2.14"},
			"127.0.0.1:2379,192.0.2.14:12379,192.0.2.10:12379"},
		{"192.0.2.99", []string{"192.0.2.10", "192.0.2.11"}, "127.0.0.1:2379,192.0.2.10:12379,192.0.2.11:12379"},
	} {
		cfg.MyIP = c.me
		if got := patroniEtcdHosts(cfg, c.ips); got != c.want {
			t.Errorf("%s of %v: got %s, want %s", c.me, c.ips, got, c.want)
		}
	}
}

func TestPatroniEtcdHostsComeFromStartedVoters(t *testing.T) {
	url := func(ip string) string { return "https://" + ip + ":12379" }
	members := []etcdmgr.Member{
		{ID: "1", Name: "node-192-0-2-11", ClientURLs: url("192.0.2.11")},
		{ID: "2", Name: "node-192-0-2-12", ClientURLs: url("192.0.2.12"), IsLearner: true},
		{ID: "3", Unstarted: true},
		{ID: "4", Name: "node-192-0-2-13", ClientURLs: url("192.0.2.13")},
		{ID: "5", Name: "node-192-0-2-14", ClientURLs: url("192.0.2.14"), Unstarted: true},
	}
	want := "127.0.0.1:2379,192.0.2.13:12379"
	if got := patroniEtcdHosts(recoveryTestConfig(), voterIPs(members)); got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
}

// After three replacements a cluster of three remembers six members.
func TestAMajorityIsCountedOfThePresentMembers(t *testing.T) {
	cfg := recoveryTestConfig()
	cfg.EtcdHosts = "192.0.2.10:12379,192.0.2.11:12379,192.0.2.12:12379,192.0.2.13:12379,192.0.2.14:12379,192.0.2.15:12379"
	if got := presentMembers(cfg); len(got) != 6 {
		t.Fatalf("before etcd was seen with quorum every remembered member counts, got %v", got)
	}
	cfg.EtcdVoters = "192.0.2.13,192.0.2.14,192.0.2.15"
	if got := strings.Join(presentMembers(cfg), ","); got != cfg.EtcdVoters {
		t.Fatalf("got %s, want the voters %s", got, cfg.EtcdVoters)
	}
	now := time.Now()
	view := proxyView{id: "db", members: presentMembers(cfg), limit: silence, answers: map[string]answer{
		"192.0.2.13": {at: now, leads: true, info: &patroni.NodeInfo{State: "running", DatabaseSystemIdentifier: "db", Timeline: 4}},
		"192.0.2.14": {at: now, info: &patroni.NodeInfo{State: "running", DatabaseSystemIdentifier: "db", Timeline: 4}},
	}}
	if got := view.primary(now); got != "192.0.2.13" {
		t.Fatalf("two of three present members answer, the proxy routes to %q", got)
	}
}

func TestMergePatroniRecoveryConfigPreservesCustomSettings(t *testing.T) {
	cfg := recoveryTestConfig()
	raw := `{"ttl":45,"postgresql":{"parameters":{"max_connections":321},"pg_hba":["local all custom peer"]},"custom":{"keep":"me"}}`
	merged, changed, err := mergePatroniRecoveryConfig(raw, cfg, specsUnknown)
	if err != nil {
		t.Fatal(err)
	}
	if !changed {
		t.Fatal("expected missing recovery invariants to be added")
	}
	var got map[string]interface{}
	if err := json.Unmarshal([]byte(merged), &got); err != nil {
		t.Fatal(err)
	}
	if got["ttl"].(float64) != 45 {
		t.Fatal("existing dynamic ttl was overwritten")
	}
	if got["custom"].(map[string]interface{})["keep"] != "me" {
		t.Fatal("unrelated dynamic configuration was not preserved")
	}
	pg := got["postgresql"].(map[string]interface{})
	if pg["parameters"].(map[string]interface{})["max_connections"].(float64) != 321 {
		t.Fatal("existing PostgreSQL parameters were overwritten")
	}
	if pg["use_pg_rewind"] != true || len(pg["pg_hba"].([]interface{})) != len(initialRules(cfg, pgDataDir()))+1 {
		t.Fatal("recovery invariants were not applied")
	}
	if !containsString(interfaceStrings(pg["pg_hba"].([]interface{})), "local all postgres peer") {
		t.Fatal("local peer authentication for credential reconciliation was not restored")
	}
	if pg["pg_hba"].([]interface{})[0] != "local all custom peer" {
		t.Fatal("custom HBA rules were overwritten")
	}

	again, changed, err := mergePatroniRecoveryConfig(merged, cfg, specsUnknown)
	if err != nil || changed || again != merged {
		t.Fatalf("merge must be idempotent: changed=%v err=%v", changed, err)
	}
}

func interfaceStrings(values []interface{}) []string {
	strings := make([]string, 0, len(values))
	for _, value := range values {
		if text, ok := value.(string); ok {
			strings = append(strings, text)
		}
	}
	return strings
}

func TestPostgresCredentialSQLIsIdempotentAndEscapesPasswords(t *testing.T) {
	sql := postgresCredentialSQL(recoveryTestConfig())
	for _, want := range []string{
		"IF NOT EXISTS",
		"CREATE ROLE replicator WITH LOGIN REPLICATION",
		"ALTER ROLE replicator WITH LOGIN REPLICATION",
		"PASSWORD 'repl''secret'",
		"ALTER ROLE postgres WITH LOGIN SUPERUSER REPLICATION",
		"PASSWORD 'super''secret'",
	} {
		if !strings.Contains(sql, want) {
			t.Fatalf("credential SQL missing %q:\n%s", want, sql)
		}
	}
}

func TestAClusterIsNotCreatedWithAPublishedPassword(t *testing.T) {
	for _, c := range []struct {
		superuser, replication string
		named                  []string
	}{
		{"s", "r", nil},
		{"postgres", "r", []string{"POSTGRES_SUPERUSER_PASSWORD"}},
		{"s", "replication", []string{"POSTGRES_REPLICATION_PASSWORD"}},
		{"", "", []string{"POSTGRES_SUPERUSER_PASSWORD", "POSTGRES_REPLICATION_PASSWORD"}},
	} {
		cfg := recoveryTestConfig()
		cfg.PostgresSuperuserPassword, cfg.PostgresReplicationPassword = c.superuser, c.replication
		err := defaultPasswordProblem(cfg)
		if (err != nil) != (c.named != nil) {
			t.Fatalf("%+v: %v", c, err)
		}
		mount := filepath.Join(t.TempDir(), "pgdata")
		if err != nil && initializePostgresCluster(cfg, mount, filepath.Join(mount, "pg18")).Error() != err.Error() {
			t.Errorf("%+v: the creation did not refuse for it", c)
		}
		for _, name := range c.named {
			if !strings.Contains(err.Error(), name) {
				t.Errorf("%+v: %v does not name %s", c, err, name)
			}
		}
	}
}

func TestPasswordsAreStoredAsSCRAMUnlessTheClusterSaysOtherwise(t *testing.T) {
	for raw, want := range map[string]string{
		`{}`: "scram-sha-256",
		`{"postgresql":{"parameters":{"password_encryption":"md5"}}}`: "md5",
	} {
		merged, _, err := mergePatroniRecoveryConfig(raw, recoveryTestConfig(), specsAgree)
		if err != nil {
			t.Fatal(err)
		}
		var root struct {
			PostgreSQL struct {
				Parameters map[string]any `json:"parameters"`
			} `json:"postgresql"`
		}
		if err := json.Unmarshal([]byte(merged), &root); err != nil {
			t.Fatal(err)
		}
		if got := root.PostgreSQL.Parameters["password_encryption"]; got != want {
			t.Errorf("%s: %v, want %s", raw, got, want)
		}
	}
}

func TestEmptyDCSConfigurationKeepsConfiguredDurabilityPolicy(t *testing.T) {
	cfg := recoveryTestConfig()
	cfg.PatroniSynchronousMode = "on"
	cfg.PatroniSynchronousModeStrict = true
	cfg.PatroniSynchronousNodeCount = 2
	cfg.PatroniFailsafeMode = true
	cfg.PatroniUseSlots = true
	raw, changed, err := mergePatroniRecoveryConfig("", cfg, specsUnknown)
	if err != nil || !changed {
		t.Fatalf("create DCS configuration: %v %v", changed, err)
	}
	var got map[string]interface{}
	if err := json.Unmarshal([]byte(raw), &got); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"synchronous_mode", "synchronous_mode_strict", "failsafe_mode"} {
		if got[key] != true {
			t.Fatalf("configured %s lost: %s", key, raw)
		}
	}
	if got["synchronous_node_count"] != float64(2) || got["postgresql"].(map[string]interface{})["use_slots"] != true {
		t.Fatal(raw)
	}
}

// The spec's replication mode is applied to a cluster whose DCS holds another,
// and quorum, the default, reaches Patroni as the string it expects.
func TestSynchronousModeFollowsTheSpec(t *testing.T) {
	cfg := recoveryTestConfig()
	cfg.PatroniSynchronousMode = config.SynchronousMode("")
	raw, changed, err := mergePatroniRecoveryConfig(`{"synchronous_mode": false}`, cfg, specsUnknown)
	if err != nil || !changed {
		t.Fatalf("%v %v", changed, err)
	}
	var got map[string]interface{}
	if err := json.Unmarshal([]byte(raw), &got); err != nil {
		t.Fatal(err)
	}
	if got["synchronous_mode"] != "quorum" {
		t.Fatalf("an asynchronous cluster must move to quorum commit: %s", raw)
	}
	for in, want := range map[string]string{"": "quorum", "quorum": "quorum", "true": "on", "on": "on", "false": "off", "off": "off"} {
		if got := config.SynchronousMode(in); got != want {
			t.Errorf("SynchronousMode(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestPrimaryStartTimeoutFollowsTheSpec(t *testing.T) {
	cfg := recoveryTestConfig()
	cfg.PatroniMasterStartTimeout = 60
	raw, changed, err := mergePatroniRecoveryConfig(`{"primary_start_timeout": 300}`, cfg, specsUnknown)
	if err != nil || !changed {
		t.Fatalf("%v %v", changed, err)
	}
	var got map[string]interface{}
	if err := json.Unmarshal([]byte(raw), &got); err != nil {
		t.Fatal(err)
	}
	if got["primary_start_timeout"] != float64(60) {
		t.Fatalf("a cluster storing another primary_start_timeout must take the spec's: %s", raw)
	}
}

// A DCS config written by an earlier image carries the client-certificate
// replication rule ahead of a plain-text one; the merge replaces both, so
// replication is accepted only over TLS.
func TestReplicationIsAcceptedOnlyOverTLS(t *testing.T) {
	cfg := recoveryTestConfig()
	raw := `{"postgresql":{"pg_hba":["local all postgres peer",` +
		`"hostssl replication replicator 0.0.0.0/0 cert clientcert=verify-full",` +
		`"hostssl all all 0.0.0.0/0 md5","host replication replicator 0.0.0.0/0 md5",` +
		`"host all all 0.0.0.0/0 md5","host app app 10.0.0.0/8 md5"]}}`
	merged, changed, err := mergePatroniRecoveryConfig(raw, cfg, specsUnknown)
	if err != nil || !changed {
		t.Fatalf("changed=%v err=%v", changed, err)
	}
	var got map[string]interface{}
	if err := json.Unmarshal([]byte(merged), &got); err != nil {
		t.Fatal(err)
	}
	hba := interfaceStrings(got["postgresql"].(map[string]interface{})["pg_hba"].([]interface{}))
	for _, rule := range hba {
		fields := strings.Fields(rule)
		if fields[0] != "local" && fields[1] == "replication" && fields[0] != "hostssl" {
			t.Fatalf("replication accepted without TLS: %q in %v", rule, hba)
		}
		if strings.Contains(rule, " cert ") {
			t.Fatalf("a certificate rule refuses the replication login before TLS password authentication: %v", hba)
		}
	}
	if !containsString(hba, "hostssl replication replicator 0.0.0.0/0 md5") || !containsString(hba, "host app app 10.0.0.0/8 md5") {
		t.Fatalf("got %v", hba)
	}

	cfg.SSLEnabled = false
	plain, _, err := mergePatroniRecoveryConfig(raw, cfg, specsUnknown)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(plain), &got); err != nil {
		t.Fatal(err)
	}
	hba = interfaceStrings(got["postgresql"].(map[string]interface{})["pg_hba"].([]interface{}))
	if !containsString(hba, "host replication replicator 0.0.0.0/0 md5") {
		t.Fatalf("without TLS replication needs its host rule: %v", hba)
	}
}

// A DCS config with timers that break Patroni's rule (which Patroni answers
// by polling every second) takes the spec's; valid timers are kept.
func TestTimersBreakingPatronisRuleTakeTheSpecs(t *testing.T) {
	cfg := recoveryTestConfig()
	cfg.PatroniTTL, cfg.PatroniLoopWait, cfg.PatroniRetryTimeout = 30, 5, 12
	merged, _, err := mergePatroniRecoveryConfig(`{"ttl":30,"loop_wait":10,"retry_timeout":30}`, cfg, specsUnknown)
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]interface{}
	if err := json.Unmarshal([]byte(merged), &got); err != nil {
		t.Fatal(err)
	}
	if got["loop_wait"] != float64(5) || got["retry_timeout"] != float64(12) || got["ttl"] != float64(30) {
		t.Fatalf("got %v", got)
	}
	merged, _, err = mergePatroniRecoveryConfig(`{"ttl":40,"loop_wait":10,"retry_timeout":15}`, cfg, specsUnknown)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(merged), &got); err != nil {
		t.Fatal(err)
	}
	if got["ttl"] != float64(40) || got["retry_timeout"] != float64(15) {
		t.Fatalf("valid timers were replaced: %v", got)
	}
}
