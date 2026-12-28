scope: '__PATRONI_SCOPE__'
namespace: /patroni/
name: __MEMBER_NAME__
# A failsafe round asks every other member on Patroni's pool, and a request
# still in flight when its round is dropped runs to its own timeout (up to 8
# seconds, past the next cycles): up to three rounds overlap,
# beside a leader race asking every member too, and Patroni's own 5.
thread_pool_size: __PATRONI_THREAD_POOL_SIZE__

log:
  level: __PATRONI_LOG_LEVEL__
  format: '%(asctime)s %(levelname)s: %(message)s'

restapi:
  listen: 0.0.0.0:__PATRONI_API_PORT__
  connect_address: __MEMBER_ADDRESS__:__HOST_PATRONI_API_PORT__
  # Unsafe endpoints answer a client holding a certificate from the cluster's
  # CA once every member presents one (verify_client: optional; reads stay
  # open). Until then they answer the members' addresses and this member's own
  # agent, listed here as well: POST /failsafe is checked against this list
  # only, never against the members Patroni read from etcd.
  allowlist: __PATRONI_API_ALLOWLIST__
  allowlist_include_members: __PATRONI_API_INCLUDE_MEMBERS__
  verify_client: __PATRONI_API_VERIFY_CLIENT__
  certfile: /etc/ssl/cluster/patroni/server.crt
  keyfile: /etc/ssl/cluster/patroni/server.key
  cafile: /etc/ssl/cluster/ca/ca.crt
  # At least as long as the primary's try of POST /failsafe (TRY_TIME in
  # patches/patroni): each is a new connection, and on a long link a lost
  # packet in its handshake costs a second or two.
  handshake_timeout: 4

etcd3:
  hosts: __PATRONI_ETCD_HOSTS__
  # This member's own etcd over loopback, then two other members'. Flux host-port
  # mappings may not support hairpin connections: without discovery Patroni does
  # not replace the loopback entry with etcd's externally advertised URL. The
  # agent rewrites the list when the membership changes.
  use_proxies: true
  protocol: __ETCD_PROTOCOL__
  cacert: /etc/ssl/cluster/ca/ca.crt
  cert: /etc/ssl/cluster/etcd/client.crt
  key: /etc/ssl/cluster/etcd/client.key

bootstrap:
  method: explicit_creation_only
  explicit_creation_only:
    command: /app/flux-agent refuse-initdb
  dcs:
    ttl: __PATRONI_TTL__
    loop_wait: __PATRONI_LOOP_WAIT__
    retry_timeout: __PATRONI_RETRY_TIMEOUT__
    maximum_lag_on_failover: __PATRONI_MAXIMUM_LAG_ON_FAILOVER__
    primary_start_timeout: __PATRONI_PRIMARY_START_TIMEOUT__
    primary_stop_timeout: __PATRONI_PRIMARY_STOP_TIMEOUT__
    synchronous_mode: __SYNCHRONOUS_MODE__
    synchronous_mode_strict: __SYNCHRONOUS_MODE_STRICT__
    synchronous_node_count: __SYNCHRONOUS_NODE_COUNT__
    failsafe_mode: __PATRONI_FAILSAFE_MODE__
__STANDBY_CLUSTER__    postgresql:
      use_pg_rewind: true
      use_slots: __PATRONI_USE_SLOTS__
      parameters:
        max_connections: 200
        shared_buffers: 256MB
        effective_cache_size: 1GB
        maintenance_work_mem: 64MB
        checkpoint_completion_target: 0.9
        wal_buffers: 16MB
        default_statistics_target: 100
        random_page_cost: 1.1
        effective_io_concurrency: 200
        work_mem: 4MB
        min_wal_size: 1GB
        max_wal_size: 4GB
        hot_standby: on
        wal_level: replica
        max_wal_senders: 10
        max_replication_slots: 10
        # WAL a rewound or briefly absent member replays from the leader: the
        # last 1 GB always, and up to 2 GB more for a member's slot.
        wal_keep_size: 1GB
        max_slot_wal_keep_size: 2GB
        # Every member archives the WAL it writes or receives to its own
        # volume; a member that needs WAL the leader recycled restores it from
        # its own or a peer's archive.
        archive_mode: always
        archive_command: '/app/flux-agent wal-archive %p %f'
        wal_log_hints: on

  initdb:
  - encoding: UTF8
  - data-checksums
  - auth-host: scram-sha-256
  - auth-local: peer

  pg_hba:
__PG_HBA__

  post_bootstrap: /app/post_bootstrap.sh

postgresql:
__MOVE_REPLICA_METHOD__  pre_promote: /app/flux-agent verify-promotion
  callbacks:
    on_role_change: /app/flux-agent on-role-change
  listen: 0.0.0.0:__POSTGRES_PORT__
  connect_address: __MEMBER_ADDRESS__:__HOST_POSTGRES_PORT__
  # Patroni reaches this member's PostgreSQL over its socket. From the listen
  # address above it would use the name localhost, which needs a hosts file
  # the postgres user can read.
  use_unix_socket: true
  data_dir: __POSTGRES_DATA_DIR__
  bin_dir: __POSTGRES_BIN_DIR__
  pgpass: /tmp/pgpass
  # A member whose pg_rewind failed, or whose timeline diverged where a rewind
  # cannot help, is cloned again from the leader. Under quorum commit the
  # diverged WAL holds no acknowledged write.
  recovery_conf:
    restore_command: '/app/flux-agent wal-restore %f %p'
  remove_data_directory_on_rewind_failure: true
  remove_data_directory_on_diverged_timelines: true
  authentication:
    replication:
      username: replicator
      password: '__POSTGRES_REPLICATION_PASSWORD__'
__CLIENT_SSL__
    superuser:
      username: postgres
      password: '__POSTGRES_SUPERUSER_PASSWORD__'
__CLIENT_SSL__
  parameters:
__LOCAL_ARCHIVE_MODE__    unix_socket_directories: '/var/run/postgresql'
    ssl: '__TLS_ENABLED__'
    ssl_cert_file: '/etc/ssl/cluster/postgres/server.crt'
    ssl_key_file: '/etc/ssl/cluster/postgres/server.key'
    ssl_ca_file: '/etc/ssl/peers/ca-bundle.crt'
    ssl_crl_file: ''
    ssl_prefer_server_ciphers: on
    ssl_ciphers: 'ECDHE-ECDSA-AES256-GCM-SHA384:ECDHE-RSA-AES256-GCM-SHA384:ECDHE-ECDSA-CHACHA20-POLY1305:ECDHE-RSA-CHACHA20-POLY1305:ECDHE-ECDSA-AES128-GCM-SHA256:ECDHE-RSA-AES128-GCM-SHA256'

__PATRONI_CTL__
# The fence (flux-agent fence) stops this container's PostgreSQL when Patroni
# stops renewing it; a Linux watchdog would reset the whole host.
watchdog:
  mode: required
  driver: flux_fence.FenceWatchdog
  device: /run/flux-fence/fence.sock
  # The fence stops PostgreSQL within milliseconds; the rest is for differences
  # between the members' clock rates.
  safety_margin: 2
tags:
  failover_priority: 1
  noloadbalance: false
  clonefrom: false
  nosync: false
