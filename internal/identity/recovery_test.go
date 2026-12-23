package identity

import (
	"strings"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/member"
	"github.com/RunOnFlux/flux-pg-cluster/internal/testkit"
)

func recoveryIdentity(cfg *config.Config, ip string, empty bool, systemID string) NodeIdentity {
	return NodeIdentity{
		AppName:                  cfg.AppName,
		PatroniScope:             cfg.PatroniScope,
		NodeName:                 member.NodeNameFromIP(ip),
		PGDataEmpty:              empty,
		PostgresSystemIdentifier: systemID,
		EtcdDataEmpty:            empty,
		MembershipView:           MembershipNames(cfg.EtcdInitialCluster),
	}
}

func TestRecoveryAuthorityAllowsOnlySoleDataNode(t *testing.T) {
	cfg := testkit.RecoveryTestConfig()
	local := recoveryIdentity(cfg, cfg.MemberAddress, true, "")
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

func TestRecoveryAuthorityAllowsUniqueDurablePrimaryAfterTotalDCSLoss(t *testing.T) {
	cfg := testkit.RecoveryTestConfig()
	local := recoveryDataIdentity(cfg, cfg.MemberAddress, "same-system-id", "replica", true)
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
	cfg := testkit.RecoveryTestConfig()
	local := recoveryDataIdentity(cfg, cfg.MemberAddress, "same-system-id", "primary", true)
	results := []peerIdentityResult{
		{IP: "192.0.2.10", Identity: recoveryDataIdentity(cfg, "192.0.2.10", "same-system-id", "primary", true)},
		{IP: "192.0.2.12", Identity: recoveryDataIdentity(cfg, "192.0.2.12", "same-system-id", "replica", true)},
	}
	if _, ok, _ := evaluateRecoveryAuthority(cfg, local, results); ok {
		t.Fatal("multiple durable primary candidates must block automatic recovery")
	}
}

func TestRecoveryAuthorityBlocksMismatchedSystemIDs(t *testing.T) {
	cfg := testkit.RecoveryTestConfig()
	local := recoveryDataIdentity(cfg, cfg.MemberAddress, "system-a", "primary", true)
	results := []peerIdentityResult{
		{IP: "192.0.2.10", Identity: recoveryDataIdentity(cfg, "192.0.2.10", "system-a", "replica", true)},
		{IP: "192.0.2.12", Identity: recoveryDataIdentity(cfg, "192.0.2.12", "system-b", "replica", true)},
	}
	if _, ok, _ := evaluateRecoveryAuthority(cfg, local, results); ok {
		t.Fatal("mismatched PostgreSQL system IDs must block automatic recovery")
	}
}

func TestRecoveryAuthorityBlocksMultipleCopiesWithRetainedEtcd(t *testing.T) {
	cfg := testkit.RecoveryTestConfig()
	local := recoveryDataIdentity(cfg, cfg.MemberAddress, "same-system-id", "primary", true)
	results := []peerIdentityResult{
		{IP: "192.0.2.10", Identity: recoveryDataIdentity(cfg, "192.0.2.10", "same-system-id", "replica", false)},
		{IP: "192.0.2.12", Identity: recoveryDataIdentity(cfg, "192.0.2.12", "same-system-id", "replica", true)},
	}
	if _, ok, _ := evaluateRecoveryAuthority(cfg, local, results); ok {
		t.Fatal("retained etcd state must block multi-copy total-DCS-loss recovery")
	}
}

func TestRecoveryAuthorityBlocksAmbiguousDurableRole(t *testing.T) {
	cfg := testkit.RecoveryTestConfig()
	local := recoveryDataIdentity(cfg, cfg.MemberAddress, "same-system-id", "primary", true)
	results := []peerIdentityResult{
		{IP: "192.0.2.10", Identity: recoveryDataIdentity(cfg, "192.0.2.10", "same-system-id", "replica", true)},
		{IP: "192.0.2.12", Identity: recoveryDataIdentity(cfg, "192.0.2.12", "same-system-id", "", true)},
	}
	if _, ok, _ := evaluateRecoveryAuthority(cfg, local, results); ok {
		t.Fatal("a missing durable role must block multi-copy recovery")
	}
}

func TestRecoveryAuthoritySelectsMostAdvancedReplicaWhenPrimaryIsGone(t *testing.T) {
	cfg := testkit.RecoveryTestConfig()
	local := recoveryReplicaIdentity(cfg, cfg.MemberAddress, "same-system-id", 7, "0/500")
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
	cfg := testkit.RecoveryTestConfig()
	local := recoveryReplicaIdentity(cfg, cfg.MemberAddress, "same-system-id", 7, "0/700")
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
	cfg := testkit.RecoveryTestConfig()
	local := recoveryReplicaIdentity(cfg, cfg.MemberAddress, "same-system-id", 7, "0/700")
	results := []peerIdentityResult{
		{IP: "192.0.2.10", Identity: recoveryReplicaIdentity(cfg, "192.0.2.10", "same-system-id", 7, "")},
		{IP: "192.0.2.12", Identity: recoveryReplicaIdentity(cfg, "192.0.2.12", "same-system-id", 7, "0/800")},
	}
	if _, ok, _ := evaluateRecoveryAuthority(cfg, local, results); ok {
		t.Fatal("a replica without durable WAL progress must block automatic recovery")
	}
}

func recoveryDataIdentity(cfg *config.Config, ip, systemID, role string, etcdEmpty bool) NodeIdentity {
	identity := recoveryIdentity(cfg, ip, false, systemID)
	identity.PostgresDurableRole = role
	identity.EtcdDataEmpty = etcdEmpty
	identity.PostgresTimeline, identity.PostgresWALPosition = 7, "0/500"
	return identity
}

func recoveryReplicaIdentity(cfg *config.Config, ip, systemID string, timeline uint64, lsn string) NodeIdentity {
	identity := recoveryDataIdentity(cfg, ip, systemID, "replica", true)
	identity.PostgresTimeline = timeline
	identity.PostgresWALPosition = lsn
	return identity
}

func TestRecoveryAuthorityBlocksUnreachableOrInconsistentPeer(t *testing.T) {
	cfg := testkit.RecoveryTestConfig()
	local := recoveryIdentity(cfg, cfg.MemberAddress, true, "")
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

func TestPostgresCredentialSQLIsIdempotentAndEscapesPasswords(t *testing.T) {
	sql := PostgresCredentialSQL(testkit.RecoveryTestConfig())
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
