# Failure modes

What a cluster survives, what clients see while it recovers, and what needs an
operator. Times are measured on a three-member cluster under a write workload
with the default timers (`PATRONI_TTL` 30, `PATRONI_LOOP_WAIT` 5,
`PATRONI_RETRY_TIMEOUT` 12) and quorum commit (`PATRONI_SYNCHRONOUS_MODE`
quorum); "outage" is the longest gap between two acknowledged writes.

## The guarantee

With quorum commit a write is acknowledged only once a majority of the members
hold it, the primary among them. A failover promotes only a member that holds every
acknowledged write. So **no acknowledged write is lost** in any failure below
that leaves the cluster a majority of its members; the price is that writes
pause when no replica can confirm them.

## Cluster size

etcd and the quorum both need a majority of members.

| Members | Failures survived with writes | What the next failure does |
|---|---|---|
| 1 | none | no availability; data only on one volume |
| 2 | none | refused at creation: etcd needs both members for a quorum, so either one's loss would stop writes |
| **3 (default)** | **one member** | a second concurrent loss makes the cluster read-only until a member returns; nothing acknowledged is lost |
| 5 | any two members, the primary among them or not | a third concurrent loss makes the cluster read-only |

Three members is the default. Five costs two more members and two more clones
per rolling replacement, and is for an app that must keep taking writes while
two members are down at once (measured: two of five lost, writes never paused).

With three members and two down, no write completes (none can be confirmed),
and once etcd has lost its majority Patroni demotes the primary to a replica
(measured: demoted 19 s after the second loss). Writes resume as soon as one
of the two returns.

## Failures and recovery

| Failure | What happens | Outage | Operator action |
|---|---|---|---|
| Primary's container or node lost | a replica holding every acknowledged write is promoted after the leader lock expires (`PATRONI_TTL`) | 32–38 s | none |
| PostgreSQL crash, Patroni alive | Patroni restarts PostgreSQL in place on the same member | ~3 s | none |
| Planned switchover | the named replica takes over | ~3 s | none |
| Primary partitioned from its peers, clients still reach it | it cannot confirm writes, so it acknowledges none; the others promote one of them | ~32 s | none |
| One replica lost | writes continue on the other; the lost member clones or catches up on return | none | none |
| One link between two members cut, the third reaching both | the primary stays: if its own etcd lost its leader to the cut, its Patroni uses another member's | none | none |
| Slow or lossy links between members (1–300 ms RTT, up to 5 % loss) | no false failovers; a commit waits one round trip to the nearest replica | 33–46 s on failover | none |
| etcd loses quorum while every member still runs (etcd links cut, every member up) | the primary keeps taking writes as long as every member answers it each loop (Patroni failsafe); a member whose answer is lost is asked again until the members' last acknowledgement could expire, and the primary stops before any replica could take over; a member whose Patroni is not running demotes the primary at once; failover is impossible until etcd returns | none (300 ms RTT and 5 % loss included) | restore etcd |
| etcd out of space (`NOSPACE`) | PostgreSQL keeps taking writes; leader changes are impossible until etcd is recovered | none | recover etcd ([cluster safety](CLUSTER_SAFETY.md)) |
| A replica too far behind (its WAL recycled on the leader) | the leader keeps the WAL members need (replication slots, up to 2 GB, plus the last 1 GB); older WAL is restored from the member's own or a peer's archive (each member archives the WAL it writes or receives, up to 2 GB); a replica that replays nothing for 15 minutes while behind the running leader is cloned again from the leader (replay is the measure, not its WAL receiver: a receiver can reconnect over and over on WAL the leader's timeline does not continue). The wait is not shortened when the leader reports the WAL removed: a segment still being written is archived once it completes and the replica then restores it, where a re-clone copies the whole database | none | none |
| A replica away through several failovers | each promoted member starts a new WAL segment at once, so no two timeline switches share a segment (a walsender serves an old timeline's end only from the next timeline's segment); the returning replica streams from the leader | none | none |
| A killed primary returns and archives its old timeline past the switch point | a member never restores a timeline's last segment from an archive when that timeline ended inside it: it reads the newer timeline's segment or streams it, and never replays the dead branch | none | none |
| A former primary whose `pg_rewind` fails or whose timeline cannot be rewound | it is cloned again from the leader; its diverged WAL holds no acknowledged write | none | none |
| A former primary stopped by its fence (a crash) whose crash recovery then fails | Patroni counts the failure as a failed rewind while another member leads on a newer timeline, and clones it again from the leader | none | none |
| The whole primary frozen past `PATRONI_TTL` (a stalled host, a paused container) | a replica takes over meanwhile; on waking, the frozen member's fence stops its PostgreSQL at once, and its Patroni, past the deadline it gave the fence, neither renews nor takes back the leader key, even one a woken etcd leader deleted, so it rejoins as a replica | the failover's | none |
| The primary's VM suspended or paused by its hypervisor past `PATRONI_TTL` | a replica takes over meanwhile; on waking the fence sees on the hardware's clocks how long the machine stood still and stops PostgreSQL (14 ms after waking from 40 s on Proxmox/KVM); where none of them shows it, the member stops once it finds the new primary (one proxy health interval) | the failover's | none while the surviving replica follows the new primary; a commit it confirms to the old one before it does is lost |
| A planned switchover, or a stop of the primary, within `PATRONI_TTL` of a failed etcd request on the primary | the replicas have promised that primary not to race; it returns their promises with the leader key. One it cannot reach waits its promise out, and the other takes over | none more | none |
| A majority of members lost at once | the cluster stops; it never initialises a new database on its own | until recovered | [majority loss and disaster recovery](CLUSTER_SAFETY.md) |

## Members lost for good

A lost member's volumes are gone and an empty member at a new address takes its
place. No acknowledged write was lost in any of these. The times on the right
count from the start of the replacements.

| Lost | Who acts | Outage | First write | Every member runs |
|---|---|---|---|---|
| 1 of 3 | nobody | 1 s | | 89 s |
| 2 of 5 | nobody | 1.1 s | | 106 s |
| 2 of 3 | the operator names the lost addresses in `FENCED_FORMER_MEMBER_ADDRESSES` | until recovered | 112–118 s | 176–189 s |
| 2 of 3 | nobody, with `REPLACE_LOST_MAJORITY=true` | until recovered | 178 s | 201 s |
| 3 of 5 | the operator, as above | until recovered | 177 s | 239 s |
| 3 of 5 | nobody, with `REPLACE_LOST_MAJORITY=true` | until recovered | 250 s | 304 s |

Five members that lose the primary and a replica at the same moment write again
after 32 s, without a replacement.

## Major upgrades

An in-place upgrade (`POSTGRES_MAJOR` raised in the spec) checks the target
against the running primary, then stops the cluster with the leader first and
links the new major. The cluster takes no writes from the leader's shutdown
until the new major starts.

| Event | Result | Outage |
|---|---|---|
| Upgrade completes | every member on the new major, one new system identifier, the old one kept as lineage | 40–90 s direct, up to 140 s through the proxy |
| `pg_upgrade --check` refuses the data | aborted before anything stops; retried after 6 h | none |
| Leader restarted before its clean shutdown | aborted; every member restarts the old major | ~26 s |
| Leader restarted after its clean shutdown | the upgrade resumes to the end | 80–100 s direct |
| Leader restarted while linking | failed: nothing starts and failover stays paused; the kept replica holds the old data with every acknowledged write | until an operator acts |

## Releases rolled onto a running cluster

FluxOS redeploys members whose image tag changed. An app whose description
carries `waitHealthy:true` and `quorum:true` is redeployed one member at a
time, each waiting for the previous to report healthy: no acknowledged write
is lost and the outage is a few seconds. Without them members may restart back
to back, which costs a failover per member.

A cluster still on an image that replicates asynchronously can lose writes its
primary acknowledged while members restart back to back; the first member on
this release moves the cluster to quorum commit as it starts, and
`waitHealthy:true` closes the remaining window. Every existing app takes both
description keys before its tag moves to this release.

A cluster created before this release holds its data at the volume's root,
where a member does not archive WAL. Once every member runs this release, the
Flux membership is stable and the cluster is healthy, the members move their
data into `pg<major>/` one at a time, under a lease in etcd: replicas first,
each restarting PostgreSQL once (no outage); then the primary switches over
to a moved standby (an outage of a few seconds) and moves as a replica. The move renames files on
one filesystem and copies nothing; a member stopped part-way finishes it when
it next starts. Each member archives once it has moved. Once every member
runs this release the etcd cluster runs at version 3.6, and an image released
before this one cannot rejoin it: its etcd 3.5 exits at start ("invalid
downgrade; server version is lower than determined cluster version"), so its
Patroni waits for etcd and PostgreSQL never starts. A member rolled back to
it stays down without touching its data (the others keep the cluster
running), and deploying this release again brings it back from its own data.
Rolling every member back stops the cluster until this release is deployed
again; no acknowledged write is lost. Before every member runs this release,
a member rolled back to the earlier image starts from its own data and rejoins:
this release keeps the cluster identity it records in the format the earlier
image reads until a major upgrade.
A major upgrade begins only once every member has moved.

## Limits

- WAL older than the leader's retention and every member's archive (2 GB
  each, `WAL_ARCHIVE_MAX_BYTES`): a member that needs it is cloned again in
  full.
- A member that still holds its data at the volume's root archives nothing:
  until it has moved, a replica that needs WAL the leader no longer holds is
  cloned again in full.
- A member on an image released before this one promotes without starting a
  new segment: while such members remain, a replica away through two of
  their failovers in one segment waits for the next segment to be archived,
  or for its 15-minute re-clone.
- The app must be an enterprise (encrypted) app: its specification holds the
  database passwords and the passphrase every certificate of the cluster is
  derived from. A member refuses to start from a public specification, and no
  cluster is created from one.
- Members talk over the internet, all with TLS from the cluster's own CA:
  etcd requires a member certificate on every connection; Patroni's REST API
  requires one for every write (restart, switchover, failover, reinitialize,
  failsafe) once every running member runs this release (a member that is down
  changes nothing), and answers the members' addresses while a running member
  is on an older image; replication requires TLS and the replication password.
- Clients may connect without TLS.
- The members of one cluster should not share a failure domain: three members
  in one data centre survive a node, not the site.
- etcd runs a 200 ms heartbeat and a 2 s election timeout, at least ten round
  trips on links up to 200 ms. An app whose members sit further apart sets
  `ETCD_HEARTBEAT_INTERVAL` and `ETCD_ELECTION_TIMEOUT` (milliseconds, the same
  on every member) in its spec; etcd reads them when it starts, so they apply
  as the spec update redeploys each member. Each member measures its round
  trip to the others and logs `link to <member>: round trip … is over a tenth of
  etcd's election timeout`, with values that fit, once when a link becomes that
  slow and once when it no longer is.
