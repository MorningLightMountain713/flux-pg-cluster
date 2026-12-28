// Package paths names every fixed path in a member's container, with the
// program that writes it and the ones that read it. A path under /tmp or /run
// lasts as long as the container; one under EtcdData or PostgresMount is on
// the member's volume and outlives it.
package paths

// What init writes at the start of a container, for every program.
const (
	// ClusterEnv holds the settings every program of the member shares.
	// init writes it; the cycle rewrites it when the membership changes.
	ClusterEnv = "/etc/cluster_env"
	// PatroniConfig is Patroni's configuration, rendered from PatroniTemplate
	// by init, by the upgrade and by the layout's conversion; the cycle keeps
	// its etcd hosts and REST rule current.
	PatroniConfig   = "/etc/patroni/patroni.yml"
	PatroniTemplate = "/app/patroni.yml.tpl"
	// CertsScript derives a cluster's certificates from its passphrase and name.
	CertsScript = "/app/generate-certs.sh"
	// PatroniPython runs Patroni.
	PatroniPython = "/opt/patroni/bin/python3"
	// ImageVersion holds the version of the image the container runs.
	ImageVersion = "/app/VERSION"
)

// Certificates, all derived by init.
const (
	// ClusterCerts holds this cluster's CA and its members' certificates.
	ClusterCerts     = "/etc/ssl/cluster"
	ClusterCA        = ClusterCerts + "/ca/ca.crt"
	EtcdClientCert   = ClusterCerts + "/etcd/client.crt"
	EtcdClientKey    = ClusterCerts + "/etcd/client.key"
	PatroniServerCrt = ClusterCerts + "/patroni/server.crt"
	PatroniServerKey = ClusterCerts + "/patroni/server.key"
	// TargetCerts holds the CA and client certificates of the app this
	// cluster moved to, which it follows after the cutover.
	TargetCerts = "/etc/ssl/target"
	// PeerCABundle is what a member's outgoing PostgreSQL connections trust:
	// its own cluster's CA, the source's while it moves, the target's once it
	// moved away. Its servers know the certificate a login shows by it.
	PeerCABundle = "/etc/ssl/peers/ca-bundle.crt"
)

// SourceCerts holds a move's source's CA and client certificates, from the
// passphrase the two apps share and the source's name. Tests point it elsewhere.
var SourceCerts = "/etc/ssl/source"

// MoveSourceIPs are a move's source's members, written by init and the cycle,
// read by restore_command. Tests point it elsewhere.
var MoveSourceIPs = "/etc/flux-move/source-ips"

// MajorToClone is the PostgreSQL major of the data a member without any will
// clone, once it is known. Tests point it elsewhere.
var MajorToClone = "/etc/flux-pg/major-to-clone"

// ContainerRuns is what this container runs and since when. The container's
// first start writes it, the member's advert carries it. Tests point it
// elsewhere.
var ContainerRuns = "/etc/flux-pg/container-runs.json"

// The member's volumes.
const (
	// PostgresMount is where the deployment mounts PostgreSQL's volume.
	PostgresMount = "/var/lib/postgresql/data"
	// PostgresRoot holds one directory per PostgreSQL major the image carries.
	PostgresRoot = "/usr/lib/postgresql"
	// PostgresSockets holds PostgreSQL's Unix socket and its lock.
	PostgresSockets = "/var/run/postgresql"
	// Backups is where dumps go unless BACKUP_DIR names another place.
	Backups = "/var/lib/postgresql/backups"
	// EtcdData is etcd's data directory. The agent keeps beside it what must
	// outlive the container and must not be copied with PostgreSQL's data.
	EtcdData = "/var/lib/etcd"
	// PatroniTTL keeps the longest ttl this member may still be bound by.
	// The cycle writes it; the pause before Patroni starts and the image's
	// advert read it.
	PatroniTTL = EtcdData + "/.flux-patroni-ttl.json"
	// PlacementCohort keeps the members this one was placed with. The cycle
	// writes it; placement recovery reads it.
	PlacementCohort = EtcdData + "/.flux-placement-cohort.json"
	// ReplacementIdentity keeps the cluster a member without data belongs to.
	// It is written when the member learns or confirms that cluster (init,
	// the cycle, a reclone) and read wherever the expected identity is asked.
	ReplacementIdentity = EtcdData + "/.flux-pg-identity.json"
)

// Sockets and views between the member's programs.
const (
	// FenceSocket is where the fence listens; Patroni's driver and the proxy
	// connect to it.
	FenceSocket = "/run/flux-fence/fence.sock"
	// WALPeersSocket is where wal-peers listens; restore_command asks it.
	WALPeersSocket = "/run/flux-wal/wal.sock"
	// PlacementView is the placement guard's last view of where Flux places
	// the app; the member's answer about its own identity and placement
	// recovery read it.
	PlacementView = "/run/flux-pg-placement.json"
	// ProxyTunnels is how many clients this member's proxy takes in tunnels, by
	// the address of the member they come from.
	ProxyTunnels = "/run/flux-proxy-tunnels.json"
)

// Marks one program leaves for another, or for its own next start, while the
// container lasts.
const (
	// FormEtcdAnew is the cycle's hint to the etcd start of a member without
	// etcd state that this member is the authority to form etcd anew. The etcd
	// start checks it again and consumes it.
	FormEtcdAnew = "/tmp/form-etcd-anew"
	// FormEtcdAnewLast is when the cycle last gave that hint.
	FormEtcdAnewLast = "/tmp/form-etcd-anew-last"
	// EtcdLastRestart is when etcd was last started or restarted. The etcd
	// start and the cycle write it; the cycle reads it before another restart.
	EtcdLastRestart = "/tmp/etcd-last-restart"
	// DesiredState counts the cycles in which Flux's list stood still; files
	// beside it, named by address, count a member's failed probes.
	DesiredState = "/tmp/desired-state-tracker"
	// NoQuorumCount and EtcdUnavailableCount count the cycle's failed looks.
	NoQuorumCount        = "/tmp/etcd-no-quorum-count"
	EtcdUnavailableCount = "/tmp/etcd-unavailable-count"
	// PatroniWait notes since when this member waits before it runs Patroni. The
	// container's first program writes it, patroni-start reads and removes it.
	PatroniWait = "/tmp/flux-patroni-wait.json"
	// PatroniHeld exists while patroni-start holds Patroni back: this member's
	// Patroni is not running and cannot take over. The upgrade reads it.
	PatroniHeld = "/tmp/flux-patroni-held"
	// CredentialsReconciled marks that the cycle set the roles' passwords
	// from the spec in this container.
	CredentialsReconciled = "/tmp/postgres-credentials-reconciled"
	// ReplicaStuckSince holds when this member was first seen replaying
	// nothing, and its replay position then.
	ReplicaStuckSince = "/tmp/flux-replica-stuck-since"
	// RESTClientCert marks that this member's REST API requires client
	// certificates.
	RESTClientCert = "/tmp/flux-rest-client-cert"
	// WALRestoreMiss names the last file no archive held, so that a miss is
	// logged once per file.
	WALRestoreMiss = "/tmp/flux-wal-restore-miss"
	// UpgradeCheck and UpgradeSockets are pg_upgrade's working directories.
	UpgradeCheck   = "/tmp/flux-pg-upgrade-check"
	UpgradeSockets = "/tmp/flux-pg-upgrade"
)
