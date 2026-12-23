"""Every setting the image reads, and the tests that prove what it does.

tests/unit/test_settings_register.py fails when the image reads a setting that
is not here or not in the README, when the README names one nothing reads, and
when a test named here is gone or no longer sets or names the setting.
"""

S = "tests/scenarios/"
G = "cmd/flux-agent/"
_SETTINGS = S + "test_settings.py::"
_PATRONI = _SETTINGS + "test_patronis_settings_reach_its_live_configuration"
_FOLLOWS = S + "test_spec_change.py::test_the_cluster_takes_a_new_spec_once_every_member_runs_it"
_PORTS = S + "test_host_ports.py::test_a_cluster_forms_serves_and_fails_over_through_its_host_ports"
_DUMPS = _SETTINGS + "test_dumps_follow_their_settings"
_BOOTSTRAP = S + "test_automatic_bootstrap.py::test_normal_entrypoint_bootstraps_once_and_preserves_data_on_restart"
_RECOVERY = S + "test_recovery_settings.py::"

PROVEN_BY = {
    "ALLOW_ANY_NODE_BOOTSTRAP": S + "test_unpinned_replacement.py::test_unpinned_empty_nodes_do_not_initialize_after_total_outage",
    "ALLOW_NEW_CLUSTER_BOOTSTRAP": S + "test_automatic_bootstrap.py::test_the_older_name_of_the_switch_bootstraps_too",
    "ALLOW_PG_DATA_WIPE": S + "test_incident_safety.py::test_another_databases_files_are_kept_although_the_wipe_switch_is_set",
    "APP_NAME": S + "test_move.py::test_a_target_copies_the_source_and_follows_it",
    "AUTO_BOOTSTRAP_IF_FRESH": _BOOTSTRAP,
    "BACKUP_DIR": _DUMPS,
    "BACKUP_ENABLED": _DUMPS,
    "BACKUP_INTERVAL_SECONDS": _DUMPS,
    "BACKUP_MAX_TOTAL_BYTES": _DUMPS,
    "BACKUP_RETENTION_COUNT": _DUMPS,
    "BOOTSTRAP_PEER_CONFIRM_CYCLES": _BOOTSTRAP,
    "BOOTSTRAP_PEER_PROBE_INTERVAL_SECONDS": _BOOTSTRAP,
    "BOOTSTRAP_PEER_PROBE_TIMEOUT_SECONDS": _BOOTSTRAP,
    "CLIENT_ACCESS": S + "test_client_access.py::test_the_setting_opens_and_closes_a_running_cluster",
    "CLIENT_ADDRESSES": S + "test_client_access.py::test_the_setting_opens_and_closes_a_running_cluster",
    "CLUSTER_SEED_IPS": _RECOVERY + "test_seed_addresses_let_a_replacement_in_whose_flux_view_is_empty",
    "DEAD_CLUSTER_RECOVERY": _RECOVERY + "test_dead_cluster_recovery_rebuilds_a_lost_etcd_or_leaves_it",
    "DESIRED_STATE_STABILITY_CYCLES": _SETTINGS + "test_the_agent_reconciles_as_set",
    "ETCD_AUTO_COMPACTION_RETENTION": _SETTINGS + "test_etcds_settings_reach_etcd",
    "ETCD_CLIENT_PORT": _PORTS,
    "ETCD_ELECTION_TIMEOUT": _SETTINGS + "test_etcds_settings_reach_etcd",
    "ETCD_HEARTBEAT_INTERVAL": _SETTINGS + "test_etcds_settings_reach_etcd",
    "ETCD_JOIN_MAX_RETRIES": _SETTINGS + "test_the_agent_reconciles_as_set",
    "ETCD_JOIN_RETRY_DELAY_SECONDS": _SETTINGS + "test_the_agent_reconciles_as_set",
    "ETCD_PEER_PORT": _PORTS,
    "ETCD_UNAVAILABLE_RECOVERY_CYCLES": _SETTINGS + "test_an_unreachable_etcd_is_counted_to_its_setting",
    "EXPECTED_POSTGRES_SYSTEM_ID": S + "test_move.py::test_a_target_pinned_to_another_cluster_copies_nothing",
    "FLUX_PLACEMENT_RECOVERY": S + "test_lost_for_good.py::test_replacements_bring_the_cluster_back",
    "HOST_ETCD_CLIENT_PORT": _PORTS,
    "HOST_ETCD_PEER_PORT": _PORTS,
    "HOST_PATRONI_API_PORT": _PORTS,
    "HOST_POSTGRES_PORT": _PORTS,
    "HOST_PROXY_PORT": _PORTS,
    "MOVE_FROM": S + "test_move.py::test_a_target_copies_the_source_and_follows_it",
    "MOVE_FROM_PORTS": S + "test_move.py::test_a_target_copies_the_source_and_follows_it",
    "PATRONI_API_PORT": _PORTS,
    "PATRONI_FAILSAFE_MODE": _PATRONI,
    "PATRONI_LOG_LEVEL": _SETTINGS + "test_replication_follows_its_settings",
    "PATRONI_LOOP_WAIT": _FOLLOWS,
    "PATRONI_MASTER_START_TIMEOUT": _PATRONI,
    "PATRONI_MASTER_STOP_TIMEOUT": _FOLLOWS,
    "PATRONI_MAX_LAG": _FOLLOWS,
    "PATRONI_RETRY_TIMEOUT": _FOLLOWS,
    "PATRONI_SYNCHRONOUS_MODE": _FOLLOWS,
    "PATRONI_SYNCHRONOUS_MODE_STRICT": _SETTINGS + "test_strict_mode_blocks_writes_without_replicas",
    "PATRONI_SYNCHRONOUS_NODE_COUNT": _SETTINGS + "test_replication_follows_its_settings",
    "PATRONI_TTL": _FOLLOWS,
    "PATRONI_USE_SLOTS": _SETTINGS + "test_replication_follows_its_settings",
    "POSTGRES_DB": _BOOTSTRAP,
    "POSTGRES_MAJOR": S + "test_major_upgrade.py::test_in_place_major_upgrade",
    "POSTGRES_PORT": _PORTS,
    "POSTGRES_REPLICATION_PASSWORD": S + "test_tls.py::test_replication_login_needs_tls_and_the_clusters_certificate",
    "POSTGRES_SUPERUSER_PASSWORD": "tests/conftest.py::pg_password",
    "PRIMARY_PLACEMENT": S + "test_primary_placement.py::test_off_keeps_a_far_primary",
    "PRIMARY_PLACEMENT_HOLD_SECONDS": S + "test_primary_placement.py::test_a_far_primary_hands_over_once_and_not_away_from_its_clients",
    "PRIMARY_PLACEMENT_INTERVAL_SECONDS": S + "test_primary_placement.py::test_a_far_primary_hands_over_once_and_not_away_from_its_clients",
    "PROXY_ENABLED": _RECOVERY + "test_members_without_the_sql_proxy_form_a_cluster_and_recover_it",
    "PROXY_HEALTH_INTERVAL_SECONDS": _SETTINGS + "test_the_proxy_asks_at_its_interval",
    "PROXY_LISTEN_PORT": _SETTINGS + "test_the_proxy_listens_and_asks_as_set",
    "RETIRED_CLUSTER_IPS": _RECOVERY + "test_retired_addresses_in_the_spec_bring_a_cluster_back_from_one_member",
    "SSL_CERT_VALIDITY_DAYS": _SETTINGS + "test_certificates_last_as_long_as_set",
    "SSL_ENABLED": S + "test_tls.py::test_replication_runs_over_tls",
    "SSL_PASSPHRASE": G + "move_certs_test.go",
    "UPDATE_INTERVAL_SECONDS": _SETTINGS + "test_the_agent_reconciles_as_set",
    "WAL_ARCHIVE_MAX_BYTES": S + "test_wal_archive_cap.py::test_every_archive_stays_within_its_cap",
}

# Read by the image and not an owner's to set.
INTERNAL = {
    "DEFAULT_POSTGRES_MAJOR": "set by the image build",
    "OLDEST_NEW_CLUSTER_MAJOR": "set by the image build",
    "FLUX_API_URL": "the test harness's mock API",
    "MY_IP": "the test harness's address; FluxOS's is found through the API",
    "PATRONI_SCOPE": "a key prefix in the cluster's own etcd; a second value is never needed",
    "FNF_COOLDOWN_SECS": "shortened by the test harness",
    "PG_WIPE_COOLDOWN_SECS": "shortened by the test harness",
}
