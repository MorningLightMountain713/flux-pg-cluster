# Flux PostgreSQL Cluster
![Version](https://img.shields.io/badge/version-2.0.0-blue.svg)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-14%E2%80%9319-blue.svg)
![Patroni](https://img.shields.io/badge/Patroni-5.0.0-green.svg)
![etcd](https://img.shields.io/badge/etcd-3.6.18-green.svg)
![Docker](https://img.shields.io/badge/Docker-required-blue.svg)

This project creates a self-configuring, highly-available PostgreSQL cluster that dynamically discovers its members through the Flux API. The cluster uses Patroni for PostgreSQL high availability, etcd for distributed coordination, and automatically adapts to nodes being added or removed from the environment.

## Prerequisites

- Docker
- Docker Compose
- Access to Flux network for API calls

## Docker image tags

Each release is published once, as `runonflux/flux-pg-cluster:<version>` (for
amd64 and arm64), and never overwritten. Name a version in the spec: FluxOS
redeploys a component whenever its tag points at a new image, on each node at
its own time, so a moving tag restarts every member after every release.

One image carries every PostgreSQL major a deployment may hold, 14 to 19.
Existing data runs on its own major; a new cluster is created at
`POSTGRES_MAJOR`, or 18 when the spec names none, and never below 15 (14 is past
end of life and is carried only to run and upgrade existing data).

The moving tags `latest`, `latest-pg15` and `latest-pg18` are pointed at a
proven version by hand (the "Point a tag at a version" workflow).

## PostgreSQL majors and upgrades

| Spec | Result |
|---|---|
| no `POSTGRES_MAJOR`, a new cluster | created at 18 |
| `POSTGRES_MAJOR=19`, a new cluster | created at 19 |
| a member without data in an existing cluster | runs the cluster's major and clones its data |
| no `POSTGRES_MAJOR`, existing data | runs the data's own major |
| `POSTGRES_MAJOR` higher than the data's | an in-place upgrade, once every member runs an image carrying it and its own spec asks for it |
| `POSTGRES_MAJOR` lower than the data's | refused: a downgrade is a dump and restore |

An in-place upgrade is run by the agents, step by step through etcd:

1. The primary takes a verified `pg_dumpall` dump into `BACKUP_DIR`.
2. Every replica stops Patroni; then the primary stops its own.
3. The primary initialises the new major to match the old cluster (encoding,
   locale, checksums), runs `pg_upgrade --check`, then `pg_upgrade --link`
   (no data is copied).
4. The primary starts the new major. `pg_upgrade` gives the cluster a new system
   identifier; the old one is kept in the cluster's lineage, so an
   `EXPECTED_POSTGRES_SYSTEM_ID` pinned before the upgrade still names it.
5. Each replica drops its old data and clones the new primary; one replica keeps
   the old data until every other has cloned, so the upgrade can be backed out.

If `pg_upgrade --check` refuses the cluster (for example a column of a `reg*`
type), the upgrade aborts, every member starts the old major again, and the
attempt is repeated after 6 hours. Writes stop for about 30–80 s.

A cluster keeps its data in `pg<major>/` inside the PostgreSQL volume, beside
its WAL archive, so a major upgrade links a sibling directory on the same
filesystem. A cluster created before 2.0.0 holds its data at the volume's
root, where a member archives nothing. Once every member runs this release,
the membership is stable and the cluster is healthy, the members move into
`pg<major>/` one at a time: replicas first, then the primary after a
switchover to a moved standby. The move renames files on one filesystem,
recorded in a journal, so a member stopped part way finishes it at its next
start. A major upgrade begins only once every member has moved. An image older
than this release does not read the moved layout: a member rolled back to it
stays down without touching its data until this release is deployed again.

### pgvector

The PostgreSQL images include the
[pgvector](https://github.com/pgvector/pgvector) server extension. It is
installed on every HA node but is not enabled automatically, so upgrading an
existing cluster does not modify any database. After every node has been
redeployed with a pgvector-capable image, enable it once in each database that
needs vector support:

```sql
CREATE EXTENSION IF NOT EXISTS vector;
```

Run the command through port 5433 so it reaches the current primary. Physical
WAL replication carries the extension catalog, vector tables, data, and indexes
to the replicas; the package installed in every image supplies the server-side
library after failover. Each node continues to use its own persistent
`/var/lib/postgresql/data` volume—do not share or filesystem-sync `PGDATA`
between nodes.

For an existing cluster, do not enable `vector` until all potential primary
nodes have been upgraded. A node running an older image does not have the
extension library and is not a safe failover target for databases that use it.

## Quick Start

New clusters can use `CREATE_CLUSTER_WHEN_EMPTY=true` for automatic, unanimously confirmed empty-deployment creation, or the explicit offline `flux-agent create-cluster` operation.
Existing deployments with persistent PGDATA and etcd can upgrade without adding
environment variables: nodes record their local database identity automatically,
and empty replacements learn it from a verified healthy initialized cluster.
`EXPECTED_POSTGRES_SYSTEM_ID` is an optional additional identity constraint.
See [creation and recovery](CLUSTER_SAFETY.md).

### Production Deployment on Flux Network

#### Architecture Overview

```
   ┌───────────────────┐       ┌───────────────────┐       ┌───────────────────┐
   │      Node 1       │       │      Node 2       │       │       Node 3      │
   │  ┌─────────────┐  │       │  ┌─────────────┐  │       │  ┌─────────────┐  │
   │  │  Your App   │  │       │  │  Your App   │  │       │  │  Your App   │  │
   │  │ (Component) │  │       │  │ (Component) │  │       │  │ (Component) │  │
   │  └──────┬──────┘  │       │  └──────┬──────┘  │       │  └──────┬──────┘  │
   │         │ :5433   │       │         │ :5433   │       │         │ :5433   │
   │  ┌──────▼──────┐  │       │  ┌──────▼──────┐  │       │  ┌──────▼──────┐  │
   │  │   Proxy     │  │       │  │   Proxy     │  │       │  │   Proxy     │  │
   │  │(primary-    │  │       │  │(primary-    │  │       │  │(primary-    │  │
   │  │  routing)   │  │       │  │  routing)   │  │       │  │  routing)   │  │
   │  └──────┬──────┘  │       │  └──────┬──────┘  │       │  └──────┬──────┘  │
   │         │         │       │         │         │       │         │         │
   │  ┌──────▼──────┐  │       │  ┌──────▼──────┐  │       │  ┌──────▼──────┐  │
   │  │ PostgreSQL  │  │       │  │ PostgreSQL  │  │       │  │ PostgreSQL  │  │
   │  │Patroni+etcd │  │       │  │Patroni+etcd │  │       │  │Patroni+etcd │  │
   │  │   PRIMARY   │◄─┼───────┼─►│  SECONDARY  │◄─┼───────┼─►│  SECONDARY  │  │
   │  │(Read+Write) │  │       │  │ (Read-Only) │  │       │  │ (Read-Only) │  │
   │  └─────────────┘  │       │  └─────────────┘  │       │  └─────────────┘  │
   └───────────────────┘       └───────────────────┘       └───────────────────┘
            │                            │                           │
            └────────────────────────────┼───────────────────────────┘
                            Replication via Public Internet
Key Points:
• Each application connects to its local proxy on port 5433
• The proxy polls Patroni to discover the current primary and forwards all connections there
• After a failover the proxy verifies the new primary and closes connections to invalidated targets
• PostgreSQL instances replicate data across nodes via public internet
• Only PRIMARY accepts writes; SECONDARY nodes are read-only
```

1. **Deploy on Flux**:
  - Log in to home.runonflux.io and navigate to Applications > Register New App.
  - Add a component for PostgreSQL.
  - For new clusters, use `runonflux/flux-pg-cluster:latest-pg18` with fresh volumes on all nodes. For an existing cluster, use the [tag for its PostgreSQL major](#docker-image-tags).
  - Add persistent Container Data for PostgreSQL at `/var/lib/postgresql/data`.
  - Add persistent Container Data for etcd at `/var/lib/etcd` (`|ml:etcd:/var/lib/etcd`). A new cluster is not created without it. Without
    it a member loses its etcd state with every container, and each update of the app makes a new one; a member of an existing cluster
    starts, says so in its log, and joins etcd again. When all members lose it, the agent rebuilds etcd from the newest of the surviving
    PGDATA copies once every member answers and they agree on the members.
  - **If you enable the built-in backups, add a separate persistent Container Data volume at `/var/lib/postgresql/backups`.** This is a sibling of the PostgreSQL data directory, so persisting `/var/lib/postgresql/data` does not persist backups. Without this volume, backups disappear when Flux replaces or reschedules the container. The image initializes the mounted directory with ownership for the `postgres` user at startup.
  - Add these ports to the `Cont. Ports` field: `[5432,5433,8008,2379,2380]`.
  - Using the `Ports` field, map those ports to new ones, for example: `[15432,15433,18008,12379,12380]`.
  - For the `Domains` field, add this: `["","","","",""]`.
  - Turn `Static IP` on. A member is known by its node's address: a node whose address changes holds a different member, which copies the whole database again. A node with a fixed address also holds back, for up to an hour, an app that did not ask for one.
  - Use the following sample to set the environment variables for the PostgreSQL component:

   ```json
   [
      "HOST_POSTGRES_PORT=15432",
      "HOST_PROXY_PORT=15433",
      "HOST_PATRONI_API_PORT=18008",
      "HOST_ETCD_CLIENT_PORT=12379",
      "HOST_ETCD_PEER_PORT=12380",
      "POSTGRES_SUPERUSER_PASSWORD=your-super-secret-password",
      "POSTGRES_REPLICATION_PASSWORD=your-replication-password",
      "POSTGRES_DB=your-app-database",
      "TLS_ENABLED=true",
      "TLS_CA_SECRET=your-ssl-passphrase",
      "CREATE_CLUSTER_WHEN_EMPTY=true"
   ]
   ```

   Deploy the app as an **enterprise (encrypted) app**. Its environment holds the database passwords and `TLS_CA_SECRET`, from which every key and certificate of the cluster is derived; a member refuses to start, and no cluster is created, from a specification the Flux API serves in the clear.

   Normal startup never creates a PostgreSQL cluster. Follow [explicit creation and migration](CLUSTER_SAFETY.md) for new databases. Existing persistent deployments do not need a new ENV for rollout. Empty replacements verify the running cluster before cloning; an optional `EXPECTED_POSTGRES_SYSTEM_ID` adds an independent constraint. Without a surviving authenticated cluster or known identity, a replacement waits for recovery and never initializes a new database.
    

2. **Connect from other Flux components**:
   ```bash
   # Recommended — connect via proxy (always routes to current primary):
   postgresql://postgres:[PASSWORD]@[PG_COMPONENT_NAME]:5433/[POSTGRES_DB]

   # With SSL (recommended):
   postgresql://postgres:[PASSWORD]@[PG_COMPONENT_NAME]:5433/[POSTGRES_DB]?sslmode=require

   # Direct connection to a specific node (bypasses proxy — use only for read replicas or diagnostics):
   postgresql://postgres:[PASSWORD]@[PG_COMPONENT_NAME]:5432/[POSTGRES_DB]
   ```
   > Replace `[PG_COMPONENT_NAME]` with the name you gave the PostgreSQL component in your Flux app (e.g. `pg`). Example: `postgresql://postgres:password@pg:5433/umami`

3. **Monitor your cluster**:
   - Access Patroni REST API: `https://your-app-name.app_{patroni_rest_api_port}.runonflux.io`


## Configuration

### Environment Variables

| Variable | Description | Default |
|----------|-------------|---------|
| `APP_NAME` | The app's name on Flux. Found through the Flux API; set it only where that is not possible. | found |
| `HOST_POSTGRES_PORT` | Host PostgreSQL port mapping | `5432` |
| `HOST_PROXY_PORT` | Host mapping for proxy port 5433. Also carries the authenticated pre-bootstrap identity probe. Defaults to the port offset implied by `HOST_POSTGRES_PORT` and `PROXY_LISTEN_PORT` (for example, `15433` when PostgreSQL is `15432`). Set it explicitly for non-consecutive mappings. | derived |
| `HOST_PATRONI_API_PORT` | Host Patroni REST API port mapping | `8008` |
| `HOST_ETCD_CLIENT_PORT` | Host etcd client port mapping | `2379` |
| `HOST_ETCD_PEER_PORT` | Host etcd peer communication port mapping | `2380` |
| `POSTGRES_PORT` | Internal PostgreSQL port | `5432` |
| `PATRONI_API_PORT` | Internal Patroni REST API port | `8008` |
| `ETCD_CLIENT_PORT` | Internal etcd client port | `2379` |
| `ETCD_PEER_PORT` | Internal etcd peer communication port | `2380` |
| `POSTGRES_SUPERUSER_PASSWORD` | PostgreSQL superuser password. No cluster is created with the default. | Required |
| `POSTGRES_REPLICATION_PASSWORD` | PostgreSQL replication user password. No cluster is created with the default. | Required |
| `CLIENT_ACCESS` | Who may log in to PostgreSQL, whose port is reachable from the internet, and to a member's proxy. `members`: the cluster's members, by their certificate, the app's components by the component's name, and `CLIENT_ADDRESSES`. `any`: everybody who has a password; logins `members` would refuse are named in the log. | `members` for a cluster created by this release, `any` for an older one |
| `CLIENT_ADDRESSES` | IPv4 addresses and networks, comma-separated, that may log in too, over TLS when `TLS_ENABLED=true` | empty |
| `POSTGRES_DB` | Application database created on first bootstrap, owned by the `admin` role. Use `postgres` to skip creation of a separate database. | `postgres` |
| `TLS_ENABLED` | Enable SSL/TLS encryption for all services. Formerly `SSL_ENABLED`. | `false` |
| `TLS_CA_SECRET` | Deterministic passphrase for certificate generation. Formerly `SSL_PASSPHRASE`. | Required if TLS_ENABLED=true |
| `TLS_CERT_VALIDITY_DAYS` | Certificate validity period in days. Formerly `SSL_CERT_VALIDITY_DAYS`. | `3650` |
| `EXPECTED_POSTGRES_SYSTEM_ID` | Optional explicit database identity constraint. Existing volumes derive their own identity; blank replacements learn and persist it from an authenticated, quorum-backed initialized cluster before cloning. Conflicting or unavailable evidence blocks learning. | empty |
| `POSTGRES_MAJOR` | The major a new cluster is created at; set above the data's major to upgrade in place ([PostgreSQL majors and upgrades](#postgresql-majors-and-upgrades)) | image default (18) |
| `PATRONI_SYNCHRONOUS_MODE` | `quorum`, `on` or `off` ([Synchronous Replication](#synchronous-replication)) | `quorum` |
| `PATRONI_SYNCHRONOUS_MODE_STRICT` | With no replica reachable, block writes rather than continue asynchronously | `false` |
| `PATRONI_SYNCHRONOUS_NODE_COUNT` | Replicas a commit waits for | enough for a majority with the primary: `1` up to three members, `2` for four or five |
| `ETCD_AUTO_COMPACTION_RETENTION` | Keyspace history etcd keeps before compacting (a duration) | `1h` |
| `ETCD_HEARTBEAT_INTERVAL`, `ETCD_ELECTION_TIMEOUT` | etcd's raft timers in milliseconds, the same on every member; an election timeout under five heartbeats or over 50 s falls back to the defaults. A member whose round trip to another is over a tenth of the election timeout logs so once, with values that fit | `200`, `2000` |
| `ETCD_*` | Any other etcd setting by its environment name, e.g. `ETCD_QUOTA_BACKEND_BYTES` (the same on every member) | etcd's |
| `PRIMARY_PLACEMENT` | `off` keeps a primary where it is; by default one far from the other members hands over ([below](#a-primary-far-from-the-others)) | `auto` |
| `PRIMARY_PLACEMENT_WORSE_FOR_SECONDS`, `PRIMARY_PLACEMENT_SECONDS_BETWEEN_HANDOVERS` | How long a primary must have been worse placed before it hands over, and the least time between two hand-overs | `3600`, `86400` |
| `MOVE_FROM`, `MOVE_FROM_PORTS` | The app this one copies and follows until it takes over, and that app's published PostgreSQL, Patroni API and etcd client ports ([below](#moving-a-cluster-to-a-new-deployment)) | empty |
| `KNOWN_MEMBER_ADDRESSES` | Optional comma-separated known peer IPs, probed in addition to discovery and persisted membership. Formerly `CLUSTER_SEED_IPS`. | empty |
| `FENCED_FORMER_MEMBER_ADDRESSES` | Operator-confirmed fenced former peers excluded from active discovery/recovery. Never use merely because Flux omitted a node. Formerly `RETIRED_CLUSTER_IPS`. | empty |
| `ALLOW_ANY_NODE_BOOTSTRAP` | Deprecated compatibility setting; cannot authorize initdb. | `false` |
| `CREATE_CLUSTER_WHEN_EMPTY` | Opt in to new database creation when all declared instances repeatedly authenticate strictly empty PGDATA and fresh etcd state, with no identity pin/history. Also permits a new database after total volume/identity loss; backups are operator-managed. Formerly `AUTO_BOOTSTRAP_IF_FRESH` and `ALLOW_NEW_CLUSTER_BOOTSTRAP`, either of which turned it on. | `false` |
| `REBUILD_ETCD_AROUND_KEPT_DATA` | Allow rebuilding DCS around pinned, preserved PGDATA after repeated unanimous evidence from all remembered active peers. An unreachable one blocks recovery until the operator fences and retires it, except a member the cluster had already replaced. Does not authorize initdb. Formerly `DEAD_CLUSTER_RECOVERY`. | `true` |
| `REPLACE_LOST_MAJORITY` | Opt into automatic majority replacement using the Flux placement list and an enforced write cutoff. Requires a complete, authoritative placement view and all old voters enrolled before failure. Formerly `FLUX_PLACEMENT_RECOVERY`. | `false` |
| `ALLOW_PG_DATA_WIPE` | Deprecated compatibility setting; mismatched PGDATA is preserved even when this is true. Operator-verified replacement is manual. | `false` |
| `ETCD_JOIN_MAX_RETRIES` | Peer-join attempts made by the deterministic candidate before evaluating bootstrap. Non-candidates wait at least 60 attempts and never bootstrap themselves. | `12` |
| `ETCD_JOIN_RETRY_DELAY_SECONDS` | Delay between peer-join retries | `10` |
| `PEER_CONFIRMATION_CYCLES` | Consecutive unanimous confirmations required before control-plane recovery. Formerly `BOOTSTRAP_PEER_CONFIRM_CYCLES`. | `3` |
| `PEER_PROBE_INTERVAL_SECONDS` | Delay between recovery confirmation cycles. Formerly `BOOTSTRAP_PEER_PROBE_INTERVAL_SECONDS`. | `10` |
| `PEER_PROBE_TIMEOUT_SECONDS` | Timeout for each peer identity probe. Formerly `BOOTSTRAP_PEER_PROBE_TIMEOUT_SECONDS`. | `5` |
| `RECONCILE_INTERVAL_SECONDS` | Update daemon reconciliation interval. Formerly `UPDATE_INTERVAL_SECONDS`. | `60` |
| `MEMBER_LIST_STABLE_CYCLES` | API desired-state cycles required before membership removal/rewrite. Formerly `DESIRED_STATE_STABILITY_CYCLES`. | `3` |
| `ETCD_UNREACHABLE_CYCLES_BEFORE_RECOVERY` | Consecutive updater cycles with local etcd unavailable before peer-evidence recovery kicks in. Formerly `ETCD_UNAVAILABLE_RECOVERY_CYCLES`. | `2` |
| `PATRONI_TTL` | Patroni DCS TTL (seconds) — how long a leader key is valid before another node may start an election | `30` |
| `PATRONI_FAILSAFE_MODE` | While etcd is unreachable the primary keeps serving as long as every other member answers it | `true` |
| `PATRONI_LOG_LEVEL` | Patroni's log level | `INFO` |
| `PATRONI_LOOP_WAIT` | Patroni main loop interval (seconds); `PATRONI_LOOP_WAIT + 2 × PATRONI_RETRY_TIMEOUT` must not exceed `PATRONI_TTL` | `5` |
| `PATRONI_RETRY_TIMEOUT` | Patroni DCS operation retry timeout (seconds) | `12` |
| `PATRONI_MAXIMUM_LAG_ON_FAILOVER` | Maximum replication lag (bytes) a replica may have and still be eligible for leader election. Default 32 MB is generous enough to tolerate WAN jitter without excluding healthy replicas. Formerly `PATRONI_MAX_LAG`. | `33554432` |
| `PATRONI_PRIMARY_START_TIMEOUT` | Seconds Patroni lets a crashed primary's recovery run before failing over; applied to the cluster at every reconcile. Formerly `PATRONI_MASTER_START_TIMEOUT`. | `60` |
| `PATRONI_PRIMARY_STOP_TIMEOUT` | Seconds Patroni waits for the primary to stop cleanly before forcibly terminating it. Formerly `PATRONI_MASTER_STOP_TIMEOUT`. | `300` |
| `PATRONI_USE_SLOTS` | Whether the leader keeps a replication slot per member, so a member that restarts or rewinds finds the WAL it needs. A slot retains at most `max_slot_wal_keep_size` (2 GB) beyond `wal_keep_size` (1 GB), and Patroni drops the slot of a member gone from the cluster. | `true` |
| `PROXY_ENABLED` | Route SQL clients on port 5433 to the primary. With `false` a client is refused there; the port stays open, because the members confirm each other's identity on it. | `true` |
| `PROXY_LISTEN_PORT` | Port the primary-routing proxy listens on inside the container | `5433` |
| `PROXY_PRIMARY_LOOKUP_INTERVAL_SECONDS` | How often (seconds) the proxy polls Patroni to discover the current primary. Formerly `PROXY_HEALTH_INTERVAL_SECONDS`. | `3` |
| `WAL_ARCHIVE_MAX_BYTES` | How much archived WAL each member keeps on its data volume, the oldest dropped first | `2147483648` (2 GB) |
| `BACKUP_ENABLED` | Enable periodic `pg_dumpall` logical backups (taken only on the healthy primary). | `false` |
| `BACKUP_INTERVAL_SECONDS` | How often a backup is attempted. Minimum 60. | `86400` (daily) |
| `BACKUP_DIR` | Directory backups are written to. Map this to a persistent / off-node volume for real durability. | `/var/lib/postgresql/backups` |
| `BACKUP_RETENTION_COUNT` | Number of most-recent backups to keep. Older ones are pruned after each successful backup. | `1` |
| `BACKUP_MAX_TOTAL_BYTES` | Cap on total backup storage in bytes (`0` = unlimited). After retention pruning, oldest backups are dropped until the total is under this cap (the newest is always kept). | `0` |

A changed spec changes a running cluster. Settings the cluster has one value of (the
`PATRONI_*` timers, modes and counts above) are taken once every member runs the new
spec, so members updated one after another never overwrite each other's; a value set
with `patronictl edit-config` gives way to the spec's. Timers Patroni cannot run with
are not applied, and `updater.err.log` says why.

`tests/helpers/settings.py` names the test that proves each setting.

### Split-Brain & Data-Loss Prevention Controls

- **First creation supports automatic opt-in or an explicit operator operation.** Automatic creation requires every declared placement to be reachable and agree on empty state and membership. It never overwrites data or an identity pin; total volume/identity loss can produce a new empty database when enabled. See [creation and recovery policy](CLUSTER_SAFETY.md).
- **Remember the original database identity automatically.** Existing PGDATA supplies it; empty replacements require authenticated, quorum-backed agreement before learning it. `EXPECTED_POSTGRES_SYSTEM_ID` is an optional extra constraint, not a rollout prerequisite.
- **Preserve healthy members.** Discovery omissions never remove a reachable healthy member or self; unreachable removals need quorum and repeated failures.
- **Preserve PostgreSQL data.** A mismatched identity is quarantined. The proxy rejects unknown/foreign identities and conflicting primaries, clears unverified targets, and closes connections to invalidated targets.
- **Recovery requires evidence from remembered active peers.** After majority loss, fence and explicitly retire unreachable former placements before authorizing control-plane recovery.
- See [CLUSTER_SAFETY.md](CLUSTER_SAFETY.md) for creation, upgrades, replacement, disaster recovery, and backup requirements.
- See [FAILURE_MODES.md](FAILURE_MODES.md) for what a cluster of each size survives, what clients see while it recovers, and what needs an operator.

### Recovering the cluster from a backup

Restore a verified physical backup to one stopped node, retain its system ID in
the recovery records (optionally also as `EXPECTED_POSTGRES_SYSTEM_ID`), and follow the fencing and
retirement procedure in [CLUSTER_SAFETY.md](CLUSTER_SAFETY.md). Empty replicas
clone the recovered database. Unknown former writers block recovery until they
are accounted for. A logical restore requires an explicitly created new cluster
and a deliberately updated deployment identity.

### Synchronous Replication

Replication is **quorum commit by default** (`PATRONI_SYNCHRONOUS_MODE=quorum`):
every replica is a voter, a commit waits for any one of them, and whichever
replica is furthest ahead may take over after a failure. A commit therefore
costs one round trip to the nearest healthy replica. From four members on it waits
for two, so that a write is on a majority and any minority may be lost at once.

| `PATRONI_SYNCHRONOUS_MODE` | Commit waits for | After the primary fails |
|---|---|---|
| `quorum` (default) | any one replica (`ANY 1 (…)`) | a voter that is not behind any other voter takes over |
| `on` | the one synchronous standby Patroni picks | only that standby may take over |
| `off` | nothing | any replica within `maximum_lag_on_failover`; acknowledged writes can be lost |

With `PATRONI_SYNCHRONOUS_MODE_STRICT=false` (default) a primary with no replica
reachable keeps accepting writes; with `true` it blocks them.

In testing, asynchronous replication lost acknowledged writes to a partitioned
primary, a fast rolling restart and back-to-back failovers. `on` lost none but
could deadlock a failover: a standby that saw a non-synchronous replica slightly
ahead of it stood down while that replica could not promote. Quorum commit has
neither fault, and on uneven links its commits wait only for the nearest replica.

### Health check and rolling updates on Flux

The image's Docker `HEALTHCHECK` (`flux-agent healthcheck`) passes once the
member's etcd is a healthy voting member and Patroni reports it ready (a
running leader, or a replica streaming within its lag limit). A replica cloning
a large database stays "starting" until the clone finishes.

FluxOS takes members of an app down in turns for updates. Put both keys in the
app's description so it never takes down more than a minority, and waits for
each member to be healthy before the next:

```
quorum:true waitHealthy:true
```

Without them, a rolling update restarts the next member as soon as the previous
container runs, before it has rejoined; with asynchronous replication that
lost acknowledged writes in testing.

Writes stop for some seconds when the primary's turn comes. It hands over to a
member that has had its turn, if there is one, so an update stops them once, or
twice when the primary's turn is the first.

### Moving a cluster from an earlier image onto this release

Images before this release replicate asynchronously by default, and FluxOS chooses the order
it replaces members in: a primary whose replicas are behind could acknowledge
writes no replica holds, and lose them when it is replaced. Switch the running
cluster to quorum commit first, through its own Patroni (Patroni 4.0 or later;
an earlier image's agent writes `synchronous_mode` only when it is missing, so the
change stays), from any member:

```
patronictl -c /etc/patroni/patroni.yml edit-config --force -s synchronous_mode=quorum
```

Wait until the primary's `SHOW synchronous_standby_names` begins with `ANY`, then
point the app's tag at the release. From then on a commit waits for a replica,
so no acknowledged write is lost whichever member is replaced first.

A spec declaring two instances is refused at creation: two etcd members need
each other for a quorum, so losing either stops writes. Use one instance (no
failover) or three or more.

### Moving a cluster to a new deployment

A bigger disk, a new name or new placement is a new Flux app. The new app copies the running one
and follows it, then takes over at a moment you choose, losing no acknowledged write:

1. Register the new app on the same image release, with the old app's `TLS_CA_SECRET`,
   `POSTGRES_SUPERUSER_PASSWORD` and `POSTGRES_REPLICATION_PASSWORD` unchanged, and
   `MOVE_FROM=<old app>` and `MOVE_FROM_PORTS=<pg>,<patroni api>,<etcd client>` (the old app's
   published ports). One member copies the old app's primary; the others clone from it; it then
   streams from the old app. The old app keeps serving throughout.
2. When the new app's members run (one `standby_leader`, the rest replicas), run on any of them,
   through FluxOS's app exec: `flux-agent move-cutover --confirm=<new app>`. It demotes the old
   app, waits until the new one has replayed every write the old one acknowledged, and promotes
   the new one; if that does not happen within 10 minutes it gives the old app back its writes.
   Run it again to resume one that was interrupted.
3. Point clients at the new app. Until then the old app's proxy forwards new connections to the
   new app's primary. The old app follows the new one, the way back, until you remove it. The new
   app does not need it any more, and its `MOVE_FROM` settings may stay or go.

Both apps must run the same PostgreSQL major and architecture; upgrade the major after the move.

## How It Works

### Startup Process

1. **Discovery Phase**: Combine Flux locations with durable membership, configured seeds, and self. Flux locations are discovery hints, not complete membership authority.
2. **Configuration Generation**: Creates Patroni and etcd configuration files using discovered IPs
3. **Service Startup**: Supervisord starts etcd, then Patroni, then the cluster update daemon

### Dynamic Membership

- **Background Process**: Continuously monitors Flux API (every 60 seconds)
- **Conservative Removal**: Never removes self or a reachable healthy member. Removing an omitted unreachable member requires quorum and repeated direct failures.
- **Self-Registration**: New nodes automatically join the cluster when they start up

### Service Management

The supervisord configuration manages seven main processes:

- **etcd**: Distributed key-value store for cluster coordination
- **fence**: Stops PostgreSQL in this container when Patroni stops renewing it (below)
- **patroni**: PostgreSQL high availability manager
- **wal-peers**: Keeps a session open to each peer for `restore_command`'s lookups (below)
- **updater**: Background daemon that maintains cluster membership
- **proxy**: TCP primary-routing proxy on port 5433 (`PROXY_ENABLED=false` refuses SQL clients), where the members also confirm each other's identity
- **backup**: Periodic `pg_dumpall` backup agent (opt-in via `BACKUP_ENABLED=true`)

### The fence

Patroni guards against two primaries by stopping PostgreSQL before its leader
key expires, and relies on a watchdog when Patroni itself cannot run (stalled,
killed, or blocked on etcd). A Linux watchdog resets the whole host, which on a
Flux node runs other apps, so each member runs a fence instead: `flux-agent
fence`, a process outside Patroni that Patroni drives as a required watchdog
(`watchdog: {mode: required, driver: flux_fence.FenceWatchdog}`; no member becomes leader without
one). Patroni arms it on promotion and renews it after each leader key update;
`PATRONI_TTL` − 2 s after the last leader key update was sent or, while etcd has
no quorum, the last round began that every member accepted, the fence stops every PostgreSQL process of the container (all stopped, then
killed; the next start replays WAL). Patroni disarms it on demotion. A Patroni
that disappears without disarming leaves it armed, so it fires on schedule.
The fence logs each kill to `fence.out.log` with the time to the millisecond.
A fence that has fired refuses the next renewal (`error fired`), and Patroni
arms it again before it keeps the leader role, or demotes. Once the deadline
Patroni last gave the fence has passed, Patroni neither renews nor takes back
the leader key, even one that is absent: a member frozen past its TTL (its
processes or container stopped, a stalled host) cannot take the cluster back from
the member promoted meanwhile when it wakes.

A hypervisor that pauses the machine stops its system clocks, and the deadline
with them. The fence therefore compares them every 20 ms with two clocks of the
hardware, the processor's cycle counter and the real-time clock, and brings the
deadline forward by the time the machine stood still: a primary whose VM was
paused past its deadline is stopped within milliseconds of waking. Where no such
clock runs on (arm64, some hypervisors), and as a second line everywhere, a
member that runs as primary and finds another holding the leader key on a newer
timeline of the same database stops its PostgreSQL (`flux-agent proxy`, every
`PROXY_PRIMARY_LOOKUP_INTERVAL_SECONDS`, 3 by default). A member that does not answer never causes it.
Between waking and the stop, a client connected to PostgreSQL directly can still
be answered.

### A primary far from the others

A commit waits for the nearest replica (the nearest
`PATRONI_SYNCHRONOUS_NODE_COUNT`). With two members 20 ms apart and a third
165 ms away, it waits 20 ms on either of the two and 165 ms on the third. A
primary that ends up on such a third member hands over by a planned switchover
when, for an hour, every check finds that:

- a commit there waits at least 50 ms more, and at least twice as long, as on
  every other member;
- every member runs this image, streams and is in the quorum, and no upgrade,
  move, layout conversion or maintenance pause is under way;

and, over the client connections of all those checks together, the members its
clients connect through would not be further from the new primary and most
clients come from known members. Together, because a client that connects for
each request is among the connections at some checks and not at others. A primary
its clients keep starts a new hour.

A check that cannot tell, because a replica is not streaming at that moment, does
not restart the hour. Before the switchover the primary fills its current 16 MB WAL
segment in small pieces, at the replicas' pace: PostgreSQL sends what is unused of
it to every replica while it shuts down, which would leave the cluster without a
primary for that long.

It happens at most once a day per cluster, and moving back would need the links
to change fourfold. `updater.out.log` names the reason (`primary placement:`).
Which member takes over when a primary fails does not depend on distance.

### etcd's leader and the Patroni primary

A newly elected etcd leader renews every lease to its full TTL. If the Patroni
primary dies while its own etcd member leads, its leader key would outlive it by
an election and a full TTL. The member that is both hands etcd's leadership to
another member whose own etcd answers as its follower, one running a healthy
replica first, when it becomes primary and on each agent cycle (`etcd leader
moved off the Patroni primary` in `updater.out.log`). A member that does not
answer is never offered it: etcd would accept the transfer and refuse every
write until it timed out.

### Which etcd Patroni uses

Patroni asks its own member's etcd first, over loopback, then up to two other
members'. While the link between a member and etcd's leader is cut, that
member's own etcd has no leader, because the others still hear it and elect no
other; through another member's etcd the primary keeps its leader key and goes on
serving. The agent rewrites the list when a member is replaced. A member's own
public address is never in it: a router without hairpin NAT refuses it.

### Timeline IDs

Each promotion starts a new PostgreSQL timeline, and PostgreSQL takes the first ID whose history
file it cannot find. A member that promoted and went away before any other member held its history
file would leave that ID free to be taken again: two branches with one ID, which `pg_rewind` cannot
tell apart, and a replica left on the other one could never rejoin. So before it promotes
(`pre_promote`, `flux-agent verify-promotion`), a member reads every timeline ID known for the
cluster (the claims in etcd under `/flux-pg/<scope>/timeline/<system id>/`, Patroni's history,
the member keys, and a count of the leader key's holders since the latest claim, which covers
members of an earlier image), writes a placeholder history file into `pg_wal` for each one it does
not hold, and claims the next ID in etcd. A promotion that cannot read or claim is refused, and
Patroni tries again on its next cycle. `promotion: timeline N claimed for this member` in
`patroni.out.log` records each claim.

### Backups

> An HA cluster protects against a node failing — it does **not** protect against a bad epoch, an operator mistake, or accidental data loss. Always keep backups of anything you care about.

Set `BACKUP_ENABLED=true` to run the built-in logical-backup agent. Behaviour:

- Dumps are taken only on the node Patroni reports as a **healthy, running primary**. Every running replica copies the primary's newest dump into its own `BACKUP_DIR` (over the members' PostgreSQL connection, checked the same way), so losing one node loses no dump. A promoted member keeps the schedule of the newest dump it holds.
- Each run streams `pg_dumpall` (compressed) to a temp file and **integrity-checks** it (valid gzip + the pg_dumpall completion marker) before it replaces anything. If the database/cluster is unhealthy or the dump is truncated, the previous good backups are left untouched — **a broken dump never overwrites a good backup**.
- After a successful backup it prunes: keeps the newest `BACKUP_RETENTION_COUNT` files (default **1**), then drops oldest files until total size is under `BACKUP_MAX_TOTAL_BYTES` (default `0` = unlimited). The just-made backup is never pruned, so the directory does not grow unbounded.

```json
"BACKUP_ENABLED=true",
"BACKUP_INTERVAL_SECONDS=86400",
"BACKUP_DIR=/var/lib/postgresql/backups",
"BACKUP_RETENTION_COUNT=1",
"BACKUP_MAX_TOTAL_BYTES=0"
```

> **Required for durable built-in backups:** when creating the Flux app, add `/var/lib/postgresql/backups` as persistent Container Data. Persisting `/var/lib/postgresql/data` does **not** cover this sibling directory. Without a separate persistent or off-node destination, backup files are lost when the container is replaced or rescheduled. For point-in-time recovery beyond a daily dump, layer on continuous WAL archiving (pgBackRest / WAL-G).

**Restore** into a fresh, isolated target initialized with a superuser name
absent from the dump, such as `restore_admin`. The agent's dump drops and
recreates roles and databases. Start the restore connected to the `postgres`
database so the script can rebuild `template1` before reconnecting.

```bash
set -o pipefail
gunzip -c /path/to/pgdumpall-TIMESTAMP.sql.gz \
  | psql -X -v ON_ERROR_STOP=1 -h RESTORE_HOST -p 5432 -U restore_admin -d postgres
```

### Access PostgreSQL

#### Primary-Routing Proxy (Recommended)

Each node runs a lightweight TCP proxy on **port 5433** that automatically routes all connections to the current Patroni primary. Your application does not need to know which node is the primary — just connect to any cluster node on port 5433 and writes will always land on the correct node, even after a failover.

```
App → any-node:5433 (proxy) → discovers primary via Patroni API → forwards to primary:5432
```

The proxy asks every member's Patroni every `PROXY_PRIMARY_LOOKUP_INTERVAL_SECONDS` (default 3 s) whether it leads, each on its own, and routes on their latest answers. An answer counts at once: after a failover new connections go to the new primary, and connections to the old one are closed. A member that does not answer in time keeps its last answer for 10 seconds, so a slow or lossy link does not interrupt connections. With no answer from most members the proxy routes nowhere.

#### Connection Strings

**Recommended (via proxy — always routes to primary):**
```
Host: [PG_COMPONENT_NAME]   (the component name you set in Flux, e.g. "pg")
Port: 5433
Database: [POSTGRES_DB]
Username: postgres
Password: [POSTGRES_SUPERUSER_PASSWORD]

postgresql://postgres:[PASSWORD]@[PG_COMPONENT_NAME]:5433/[POSTGRES_DB]

# With SSL enabled:
postgresql://postgres:[PASSWORD]@[PG_COMPONENT_NAME]:5433/[POSTGRES_DB]?sslmode=require
```

**Direct connection (bypasses proxy — use only for read replicas or diagnostics):**
```
Host: [PG_COMPONENT_NAME]
Port: 5432
Database: [POSTGRES_DB]
Username: postgres
Password: [POSTGRES_SUPERUSER_PASSWORD]

postgresql://postgres:[PASSWORD]@[PG_COMPONENT_NAME]:5432/[POSTGRES_DB]
```

**For external connections (from host machine or remote clients),** whose address `CLIENT_ADDRESSES` lists ([who may log in](#who-may-log-in)):
```
# Via proxy (recommended for writes):
postgresql://postgres:[PASSWORD]@localhost:[HOST_PROXY_PORT]/[POSTGRES_DB]
# e.g. if mapped to 15433: postgresql://postgres:[PASSWORD]@localhost:15433/[POSTGRES_DB]

# Direct to a node (read-only or diagnostics):
postgresql://postgres:[PASSWORD]@localhost:[HOST_POSTGRES_PORT]/[POSTGRES_DB]
# e.g. if mapped to 15432: postgresql://postgres:[PASSWORD]@localhost:15432/[POSTGRES_DB]
```

**For local testing with multiple nodes** (using `docker-compose.yml` default mappings):
- Node 1 proxy (routes to primary): `postgresql://postgres:[PASSWORD]@localhost:5435/postgres`
- Node 1 direct: `postgresql://postgres:[PASSWORD]@localhost:5432/postgres`
- Node 2 direct: `postgresql://postgres:[PASSWORD]@localhost:5433/postgres`
- Node 3 direct: `postgresql://postgres:[PASSWORD]@localhost:5434/postgres`

**With SSL enabled, add `?sslmode=require` to any connection string above.**


### Who may log in

With `CLIENT_ACCESS=members` and `TLS_ENABLED=true`:

| Who | What it needs |
|---|---|
| A component of the app, by the PostgreSQL component's name | the password |
| An address `CLIENT_ADDRESSES` lists | TLS and the password |
| Anybody else at PostgreSQL's port, by a node's public address | a certificate of the cluster's CA and the password |
| Anybody else at a member's proxy | refused |

A public address proves nothing: other apps on a node share it. So a component that uses its own node's public address counts as anybody else. The
component's name works on every node; the public address does not where the router has no hairpin NAT. Without TLS there are no certificates, and a
member is known by its address. Before you set it on a cluster that runs
with `any`, look for `CLIENT_ACCESS=members would refuse it` in the members' logs: each line names an address that relies on `any`. It is
repeated once an hour while the login is seen, and kept in etcd under `/flux-pg/<scope>/outside_logins/`: `<member>` holds what came to that member's
PostgreSQL port, `<member>/proxy` what came to its proxy. Rules of your own in Patroni's `pg_hba` are kept.

### Passwords and encryption

Passwords are stored as SCRAM. `postgres`, `replicator` and an `admin` that still has the password it was created with are stored again when a
primary starts on this release; a role of your own keeps its form until its password is set again, and logs in either way. A client needs a
driver with SCRAM (libpq 10 or later).

With `TLS_ENABLED=true` a connection through a member's proxy is encrypted from that node to the primary's: by the client's own TLS, end to end, or
by the proxy when the client uses none. The proxy accepts only a primary with a certificate of the cluster's CA.

### Patroni REST API

Each member serves Patroni's REST API on port 8008, over TLS when
`TLS_ENABLED=true`. Reads (`GET /cluster`, `GET /patroni`, `GET /health`) are
open. Writes (restart, reinitialize, switchover, failover, config, failsafe)
require a client certificate from the cluster's CA once every running member
runs this release; while a running member is on an older image, or with TLS
off, they answer the members' addresses only. Every member presents its own
certificate on these calls.

While etcd has no quorum the primary keeps running as long as every member
accepts its `POST /failsafe` (Patroni failsafe mode, on by default). The image
patches Patroni ([below](#patroni-patches-and-driver)): a thread beside the HA loop asks the members once a
renewal of the leader key is overdue, every member until it answers, and once every
member has accepted, the fence (below) is set to stop PostgreSQL before any
replica may take over. A member that accepts stays out of the leader race for
`PATRONI_TTL` from then, so the primary always stops first.

### Patroni patches and driver

`patches/patroni/` holds the changes to the pinned Patroni as commits, with their
tests. They apply in order, exactly, or the build fails:

1. *A crash recovery that PANICs behind a newer leader fails the rewind*: the
   member is cloned again.
2. *Watchdogs from external drivers, with deadlines*: `watchdog.driver` can name a
   class outside Patroni, and a watchdog can be given the moment to stop
   PostgreSQL at.
3. *etcd: apply a changed hosts list on reload when use_proxies is set*: a replaced
   member's address reaches Patroni without a restart.
4. *Failsafe: keep asking the members beside the HA loop*: with a watchdog that
   takes no deadlines, Patroni's own behaviour is unchanged. A primary that is
   shutting down asks nobody, so its members take the leader key as it gives it back.
5. *Etcd3: a new list of keys does not hide this client's own writes*: a primary
   always sees the leader key it has just written.
6. *Failsafe: a member writes the topology only once its PostgreSQL leads*: a member
   whose promotion `verify-promotion` refused leaves `/failsafe` as the last leader wrote
   it, so the other members stay in the leader race.
7. *Failsafe: a primary that gives its key back returns the members' promises*: a
   member that kept out of the leader race for a primary may lead as soon as that
   primary has stopped or handed over. A leader key whose deletion failed is deleted
   again.

`patroni-drivers/flux_fence.py` is the fence's driver, outside the patches.
`scripts/test-patroni.sh` runs Patroni's unit tests on the patched release and the
driver's check.

To move to a new Patroni release: in a Patroni clone, `git am` the patches on the
current release's tag and rebase that branch onto the new tag; compare the two
with `git range-diff`; read upstream's changes to `update_lock`, `_run_cycle`,
`_handle_dcs_error`, `check_failsafe_topology` and `patroni/watchdog/`, which can
change what a patch means without a conflict; write the patches back with `git
format-patch -N --zero-commit --no-signature`; change the pin in
`requirements-runtime.*`; then run `scripts/test-patroni.sh` and the failsafe, fence
and frozen-primary scenarios.

## Files Overview

- **Dockerfile**: Multi-stage build — Go binary compiled inside Docker, no local Go toolchain needed
- **docker-compose.yml**: Service definition with networking and volumes
- **patroni.yml.tpl**: Template for Patroni configuration
- **patches/patroni/**, **patroni-drivers/**: Changes to Patroni, and the fence's watchdog driver
- **supervisord.conf**: Process management configuration (etcd, fence, wal-peers, patroni, updater, proxy, backup)
- **cmd/flux-agent/**: the agent binary's table of subcommands
- **internal/**: the agent, a package per concern. A package imports only packages before it in this list: the tools
  (`log`, `errors`, `version`, `files`, `keys`, `paths`, `config`, `fluxapi`, `etcdmgr`, `patroni`, `fence`, `proc`, `pg`),
  then `member`, `pgdata`, `settings`, `identity`, `access`, `placement`, `patronicfg`, `wal`, `backup`, `move`, `upgrade`,
  `proxy`, `etcdboot`, `guard`, `cycle`. `testkit` holds what the packages' tests share.

### Local Testing

For local development and testing, this repository includes a complete mock environment:

1. **Start local test cluster**:
   ```bash
   docker compose up -d --build
   ```

2. **Access local services**:
   - **Mock Flux API**: http://localhost:8080
   - **Primary-routing proxy** (node 1): `localhost:5435` → always connects to current primary
   - **PostgreSQL direct** (per-node):
     - Node 1: `localhost:5432`
     - Node 2: `localhost:5433`
     - Node 3: `localhost:5434`
   - **Patroni APIs**: localhost:8008, 8009, 8010
   - **etcd endpoints**: localhost:2379, 2381, 2383

3. **Connect to PostgreSQL**:
   ```bash
   # Via proxy — always goes to primary (recommended):
   psql -h localhost -p 5435 -U postgres
   # Password: supersecretpassword

   # Direct to node 1:
   psql -h localhost -p 5432 -U postgres
   ```

4. **See what the cluster does**:
   ```bash
   curl -sk https://localhost:8008/cluster | python3 -m json.tool    # members, roles, lag (any member's Patroni port)
   docker compose logs -f postgres-node1
   docker exec flux-pg-cluster-postgres-node1-1 tail -f /var/log/supervisor/patroni.err.log   # also etcd, updater, proxy
   ```

5. **Stop it**: `docker compose down` keeps the volumes, `docker compose down -v` deletes them.

The local setup includes:
- **3-node PostgreSQL cluster** with automatic failover, TLS on, settings from the repository's `.env`
- **Mock Flux API**: nginx serving the node list and the app's specification as static JSON from `mock-api/apps/`
  (the test suite below builds `mock-api/server.py` instead, whose admin endpoints change the list mid-test)
- **Isolated Docker network** simulating real deployment
- **All services** running on separate ports for testing

### Integration Test Suite

The suite under `tests/` drives a three-member compose cluster with a mock Flux
API. Run it from a container on the docker host, which carries Python, the
docker CLI, compose and buildx:

```bash
./scripts/run-tests.sh tests/ -v                       # everything that needs no option
./scripts/run-tests.sh tests/scenarios/test_measured_failover.py -v -s --timers production [--synchronous]
```

Many suites need options, and some start from production's image. `tests/lanes.txt` lists the whole suite as lanes, each a set
of cases with its options that runs on one cluster; `scripts/run-lanes.sh` runs them one after the other, all of them (a full
pass) or the ones named:

```bash
./scripts/run-lanes.sh n-failover n-timeline           # logs in test-results/lanes/
```

| Suite | What it measures |
|---|---|
| `test_measured_failover` | RTO and lost writes when the primary is killed, its postmaster crashes, it is switched over or partitioned |
| `test_network_matrix` (`--network-matrix`) | leader changes, write latency and failover across RTT 1–300 ms and loss 0–5 % |
| `test_etcd_space` (`--etcd-env ETCD_QUOTA_BACKEND_BYTES=…`) | compaction under rewritten history; NOSPACE and its recovery |
| `test_release_rollout` (`--rollout-from-image`) | a release rolled onto a running cluster, member by member; the layout conversion that follows, a member stopped part way through its move, and a rollback to the earlier image afterwards |
| `test_failsafe`, `_one_sided`, `_after_replacement` | the primary through an etcd outage on slow lossy links, cut off from etcd while its replicas keep it (no replica promotes before it stops), and after a member was replaced |
| `test_major_upgrade`, `_from_production`, `_refused` | in-place major upgrades, from both layouts, and a refused one |
| `test_consistency` (`--elle-seconds`) | Elle checks a list-append history recorded under random faults for snapshot isolation |
| the remaining `test_*` | bootstrap, replacement, identity, placement and recovery safety |

Every measured run writes its timeline and results to `test-results/`. A
writer inserts a numbered row every 100 ms through the proxy and directly: RTO
is its longest gap between acknowledged writes, and lost writes are
acknowledged rows missing afterwards. `PGC_PROJECT` names the compose project,
`UBUNTU_MIRROR` the archive the image builds from. The Go tests that run etcd
need `etcd` on `PATH`; set `REQUIRE_ETCD=1` to fail rather than skip without it.

The mock Flux API (`mock-api/server.py`) exposes admin endpoints for injecting failures mid-test:
- `POST /admin/set-nodes` — update the node list the cluster sees
- `POST /admin/set-delay` — simulate API latency
- `POST /admin/set-error` — inject API errors
- `POST /admin/reset` — restore initial state


### Logs

Check logs for each component:
```bash
/var/log/supervisor/patroni.out.log
/var/log/supervisor/patroni.err.log   # Patroni and PostgreSQL, with restore_command's lines
/var/log/supervisor/etcd.out.log
/var/log/supervisor/fence.out.log     # arms, disarms and kills
/var/log/supervisor/wal-peers.out.log # each restore lookup it served, with its time
/var/log/supervisor/updater.out.log
/var/log/supervisor/proxy.out.log
/var/log/supervisor/backup.out.log
```

Each member archives its WAL in `wal-archive/<system id>/` beside its data.
`restore_command` (`flux-agent wal-restore`) takes a file from this member's
archive, else asks every peer Patroni lists at once and takes it from the first
that holds it. It asks through `wal-peers`, which keeps one `psql` session per
peer open, so a lookup costs a peer one round trip rather than a new TLS
connection; when `wal-peers` does not answer, `wal-restore` connects to the
peers itself. PostgreSQL also asks for files nobody holds (the next timeline's
history at every promotion); such a miss is logged once per file, with each
peer's answer:

```
wal-restore 000000030000000000000005: not in this member's archive; peers: 10.0.0.2: not held; 10.0.0.3: not held
```

### Dependency maintenance

The agent is built with Go 1.27.5. Patroni 5.0.0 runs under
`/opt/patroni/bin/python3`, installed from `requirements-runtime.txt`, which
`scripts/compile-requirements.sh` compiles from `requirements-runtime.in` with
every transitive dependency pinned by hash. etcd and etcdctl 3.6.18 come from
the upstream release, checked against its published SHA-256. PostgreSQL
packages come from PGDG, whose signing key the build checks by fingerprint.

The package-audit workflow runs the Go tests (with etcd installed), `go vet` and
govulncheck, builds the image and the mock API, and rejects fixable high and
critical findings.

## Related Projects

- Flux Postgres Cluster: [https://github.com/RunOnFlux/flux-pg-cluster](https://github.com/RunOnFlux/flux-pg-cluster)
- Flux MongoDB Cluster: [https://github.com/RunOnFlux/flux-mongodb-cluster](https://github.com/RunOnFlux/flux-mongodb-cluster)
- Flux Redis Cluster: [https://github.com/RunOnFlux/flux-redis-cluster](https://github.com/RunOnFlux/flux-redis-cluster)
