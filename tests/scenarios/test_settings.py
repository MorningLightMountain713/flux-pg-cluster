"""Every setting an owner can put in the spec, at a value that is not its default, does what the README says.

One cluster runs with all of them changed and each is read back where it takes
effect: PostgreSQL's own settings, etcd's command line, Patroni's live
configuration, the certificates, the dumps on disk. Settings whose effect is a
behaviour have scenarios of their own; tests/helpers/settings.py names the test
of each.
"""
from __future__ import annotations

import json
import re
import subprocess
import threading
import time
from datetime import datetime

import psycopg2
import pytest

from tests.helpers.cluster import BASE_NODES
from tests.helpers.former_names import former_names_overlay
from tests.helpers.lifecycle import start_new_cluster
from tests.helpers.measure import node_for_member
from tests.helpers.shell import sh
from tests.helpers.waiting import wait_until

PATRONI = {
    "PATRONI_TTL": ("ttl", 44),
    "PATRONI_LOOP_WAIT": ("loop_wait", 4),
    "PATRONI_RETRY_TIMEOUT": ("retry_timeout", 13),
    "PATRONI_MAXIMUM_LAG_ON_FAILOVER": ("maximum_lag_on_failover", 1048576),
    "PATRONI_PRIMARY_START_TIMEOUT": ("primary_start_timeout", 47),
    "PATRONI_PRIMARY_STOP_TIMEOUT": ("primary_stop_timeout", 123),
    "PATRONI_FAILSAFE_MODE": ("failsafe_mode", False),
    "PATRONI_SYNCHRONOUS_MODE": ("synchronous_mode", True),
    "PATRONI_SYNCHRONOUS_MODE_STRICT": ("synchronous_mode_strict", True),
    "PATRONI_SYNCHRONOUS_NODE_COUNT": ("synchronous_node_count", 2),
}
PROXY_PORT = 6433
BACKUPS = "/var/lib/postgresql/backups/elsewhere"
SETTINGS = {
    **{name: {True: "true", False: "false"}.get(value, str(value)) for name, (_, value) in PATRONI.items()},
    "PATRONI_SYNCHRONOUS_MODE": "on",
    "PATRONI_USE_SLOTS": "false",
    "PATRONI_LOG_LEVEL": "DEBUG",
    "ETCD_HEARTBEAT_INTERVAL": "310",
    "ETCD_ELECTION_TIMEOUT": "3100",
    "ETCD_AUTO_COMPACTION_RETENTION": "37m",
    "ETCD_QUOTA_BACKEND_BYTES": "1073741824",
    "PROXY_LISTEN_PORT": str(PROXY_PORT),
    "PROXY_PRIMARY_LOOKUP_INTERVAL_SECONDS": "6",
    "TLS_CERT_VALIDITY_DAYS": "401",
    "RECONCILE_INTERVAL_SECONDS": "7",
    "MEMBER_LIST_STABLE_CYCLES": "4",
    "ETCD_JOIN_RETRY_DELAY_SECONDS": "3",
    "ETCD_JOIN_MAX_RETRIES": "5",
    "ETCD_UNREACHABLE_CYCLES_BEFORE_RECOVERY": "9",
    "BACKUP_ENABLED": "true",
    "BACKUP_DIR": BACKUPS,
    "BACKUP_INTERVAL_SECONDS": "60",
    "BACKUP_RETENTION_COUNT": "2",
}
# One member keeps no more dumps than fit in a byte: only the newest.
CAPPED = {"BACKUP_MAX_TOTAL_BYTES": "1"}
CAPPED_NODE = "postgres-node2"


@pytest.fixture(scope="module")
def running_cluster(request, project_dir, compose_cmd, built_image):
    previous = compose_cmd[:]
    override = project_dir / ".pytest_cache" / "settings.json"
    override.parent.mkdir(exist_ok=True)
    override.write_text(json.dumps({"services": {
        name: {"environment": SETTINGS | (CAPPED if name == CAPPED_NODE else {})} for name in BASE_NODES
    }}))
    compose_cmd[:] = previous + ["-f", str(override)]
    if request.config.getoption("--former-names"):
        compose_cmd += ["-f", str(former_names_overlay(project_dir, compose_cmd, "former-names-settings"))]
    try:
        subprocess.run(compose_cmd + ["down", "-v", "--remove-orphans"], cwd=project_dir, check=True)
        start_new_cluster(project_dir, compose_cmd)
        yield
    finally:
        subprocess.run(compose_cmd + ["down", "-v", "--remove-orphans"], cwd=project_dir, check=False)
        compose_cmd[:] = previous


def test_patronis_settings_reach_its_live_configuration(cluster):
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    config = json.loads(sh(cluster, "postgres-node1", "curl -sk https://127.0.0.1:8008/config"))
    got = {env: config.get(key) for env, (key, _) in PATRONI.items()}
    assert got == {env: value for env, (_, value) in PATRONI.items()}
    assert config["postgresql"]["use_slots"] is False


def test_replication_follows_its_settings(cluster):
    primary = node_for_member(cluster.get_leader())
    names = wait_until("the primary never waited for two synchronous replicas",
                   lambda: (lambda s: s if s.startswith("2 (") or s.startswith("FIRST 2 (") else "")(
                       cluster.exec_sql("SHOW synchronous_standby_names")[0][0]))
    assert names.count("node-") == 2, names
    assert cluster.exec_sql("SELECT count(*) FROM pg_replication_slots") == [(0,)], "PATRONI_USE_SLOTS=false left slots"
    assert " DEBUG: " in sh(cluster, primary, "tail -n 400 /var/log/supervisor/patroni.err.log")


def test_strict_mode_blocks_writes_without_replicas(cluster, pg_password):
    """With both replicas down a commit waits, and it is acknowledged once they are back."""
    primary = node_for_member(cluster.get_leader())
    replicas = [n for n in BASE_NODES if n != primary]
    cluster.exec_sql("CREATE TABLE IF NOT EXISTS strict_probe (v int)")
    waiting = ("SELECT count(*) FROM pg_stat_activity WHERE wait_event = 'SyncRep' "
               "AND application_name = 'strict-probe'")
    acknowledged = threading.Event()

    def write():
        conn = psycopg2.connect(host=BASE_NODES[primary].ip, port=5432, dbname="postgres", user="postgres",
                                password=pg_password, sslmode="require", connect_timeout=5, application_name="strict-probe")
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("INSERT INTO strict_probe VALUES (1)")
        acknowledged.set()
        conn.close()

    for name in replicas:
        sh(cluster, name, "supervisorctl stop patroni")
    try:
        time.sleep(50)  # past the leader key's TTL: Patroni has seen both leave
        writer = threading.Thread(target=write, daemon=True)
        writer.start()
        wait_until("the commit never waited for a replica", lambda: cluster.exec_sql(waiting) == [(1,)], timeout=20)
        assert not acknowledged.wait(15), "a commit was acknowledged with no replica up"
        assert cluster.exec_sql(waiting) == [(1,)]
    finally:
        for name in replicas:
            sh(cluster, name, "supervisorctl start patroni")
    assert acknowledged.wait(120), "the commit was not acknowledged once the replicas were back"
    cluster.wait_for_healthy(expected_members=3, timeout=300)


def test_etcds_settings_reach_etcd(cluster):
    for node in BASE_NODES:
        line = sh(cluster, node, "tr '\\0' ' ' < /proc/$(pgrep -o -x etcd)/cmdline; tr '\\0' ' ' < /proc/$(pgrep -o -x etcd)/environ")
        for want in ("--heartbeat-interval=310", "--election-timeout=3100", "--auto-compaction-retention=37m",
                     "ETCD_QUOTA_BACKEND_BYTES=1073741824"):
            assert want in line, f"{node}: {want} not in {re.sub(r'PASSWORD=[^ ]*', 'PASSWORD=…', line)[:1500]}"


def test_the_proxy_listens_and_asks_as_set(cluster, pg_password):
    for cfg in BASE_NODES.values():
        with psycopg2.connect(host=cfg.ip, port=PROXY_PORT, dbname="postgres", user="postgres", password=pg_password,
                              sslmode="require", connect_timeout=10) as conn, conn.cursor() as cur:
            cur.execute("SELECT pg_is_in_recovery()")
            assert cur.fetchone() == (False,)
        with pytest.raises(psycopg2.OperationalError):
            psycopg2.connect(host=cfg.ip, port=5433, dbname="postgres", user="postgres", password=pg_password, connect_timeout=5)


def test_the_proxy_asks_at_its_interval(cluster, faults):
    """Counted where the requests arrive: one new connection from another member's proxy per interval."""
    asked, by = (BASE_NODES[n] for n in ("postgres-node2", "postgres-node3"))
    rule = f"INPUT -s {by.ip} -p tcp --dport 8008 --syn -j ACCEPT"
    count = faults._in_netns(asked.container_name, f"iptables -I {rule}; iptables -Z INPUT; sleep 60; "
                                                   f"iptables -nvxL INPUT | awk '/dpt:8008/{{print $1; exit}}'; iptables -D {rule}")
    assert 9 <= int(count.split()[-1]) <= 14, f"{count.split()[-1]} requests in 60 s at PROXY_PRIMARY_LOOKUP_INTERVAL_SECONDS=6"


def test_certificates_last_as_long_as_set(cluster):
    out = sh(cluster, "postgres-node1", "openssl x509 -noout -dates -in /etc/ssl/cluster/postgres/server.crt")
    start, end = (datetime.strptime(re.search(f"{key}=(.*) GMT", out).group(1), "%b %d %H:%M:%S %Y") for key in ("notBefore", "notAfter"))
    assert (end - start).days == 401, out


def test_the_agent_reconciles_as_set(cluster):
    log = wait_until("the agent never logged a stable view", lambda: (lambda t: t if "/4)" in t else "")(
        sh(cluster, "postgres-node1", "cat /var/log/supervisor/updater.out.log")))
    assert "sleeping for 7 seconds" in log
    assert re.search(r"stable=false \(3/4\)", log) and re.search(r"stable=true \(4/4\)", log), \
        "the member list counted as stable before or after its fourth cycle"
    joins = {n: sh(cluster, n, "cat /var/log/supervisor/etcd.*.log") for n in BASE_NODES}
    assert any("retrying in 3s" in j for j in joins.values()), "no member waited ETCD_JOIN_RETRY_DELAY_SECONDS"
    assert any(re.search(r"peer discovery attempt \d+/5\b", j) for j in joins.values()), \
        "the candidate did not count to ETCD_JOIN_MAX_RETRIES"


def test_an_unreachable_etcd_is_counted_to_its_setting(cluster):
    replica = next(n for n in BASE_NODES if n != node_for_member(cluster.get_leader()))
    sh(cluster, replica, "supervisorctl stop etcd")
    try:
        wait_until("the agent never counted its etcd as unavailable", lambda: re.search(
            r"etcd unavailable counter: \d+/9\b", sh(cluster, replica, "cat /var/log/supervisor/updater.out.log")), timeout=90)
        assert "RUNNING" not in sh(cluster, replica, "supervisorctl status etcd"), "etcd was restarted before the ninth cycle"
    finally:
        sh(cluster, replica, "supervisorctl start etcd")
    cluster.wait_for_healthy(expected_members=3, timeout=300)


@pytest.mark.timeout(1200)
def test_dumps_follow_their_settings(cluster):
    """On every member, where BACKUP_DIR says: the newest two, or only the newest where the cap is smaller than one."""
    primary = node_for_member(cluster.get_leader())
    seen: set[str] = set()

    def dumps(node: str) -> list[str]:
        return sh(cluster, node, f"ls {BACKUPS} 2>/dev/null | grep '^pgdumpall-.*gz$' | sort").split()

    def four_were_taken():
        seen.update(dumps(primary))
        return len(seen) >= 4

    wait_until("the primary did not take four dumps a minute apart", four_were_taken, timeout=700)
    taken = sorted(datetime.strptime(n, "pgdumpall-%Y%m%dT%H%M%SZ.sql.gz") for n in seen)
    gaps = [(b - a).total_seconds() for a, b in zip(taken, taken[1:])]
    assert all(55 <= g <= 130 for g in gaps), f"BACKUP_INTERVAL_SECONDS=60, checked once a minute, dumped {gaps} s apart"
    for node in BASE_NODES:
        want = 1 if node == CAPPED_NODE else 2
        wait_until(f"{node} keeps {dumps(node)}, not {want}", lambda n=node, w=want: len(dumps(n)) == w, timeout=200)
    assert sh(cluster, primary, "ls /var/lib/postgresql/backups/pgdumpall-*.gz 2>/dev/null") == ""
