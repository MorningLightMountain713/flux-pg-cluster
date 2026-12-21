"""A move to a new deployment: a target app copies the source and follows it.

The compose cluster is the source. Three more members form the target app
(its own name, etcd and locations), deployed with MOVE_FROM naming the source:
one of them copies the source's primary, the others clone from it, and every
row the source commits reaches the target, while the source keeps serving.
"""
from __future__ import annotations

import threading
import time

import psycopg2
import pytest

from tests.helpers.cluster import BASE_NODES, EXTRA_NODES
from tests.helpers.evidence import save_member_logs
from tests.helpers.measure import PG_PORT, node_for_member
from tests.helpers.timeline import RESULTS_DIR

TARGET_APP = "pg-target"
TARGET_NODES = ["test-node4", "test-node5", "test-node6"]
FOLLOW_SECONDS = 900


def _env(cluster, node: str) -> dict[str, str]:
    return dict(item.split("=", 1) for item in cluster._container(node).attrs["Config"]["Env"] if "=" in item)


def _local_sql(cluster, node: str, query: str) -> str:
    out = cluster._container(node).exec_run(["psql", "-X", "-At", "-U", "postgres", "-c", query], user="postgres")
    return out.output.decode(errors="replace").strip() if out.exit_code == 0 else ""


def remove_target(cluster, test_name: str) -> None:
    """Remove the target's members, keeping their logs."""
    target = RESULTS_DIR / f"target-{test_name}-{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}"
    for n in TARGET_NODES:
        try:
            save_member_logs(cluster._container(n), target / n)
        except Exception:  # a member that never started has no logs to keep
            pass
        cluster.remove_fresh_node(n)


def deploy_target(cluster, mock_api, extra_env: dict[str, str] | None = None) -> str:
    """Deploy the target app's three members, moving from the compose cluster; returns the source's app name."""
    env = _env(cluster, "postgres-node1")
    source_app = env.get("APP_NAME", "postgres-cluster")
    ports = ",".join(env.get(k, d) for k, d in (("HOST_POSTGRES_PORT", "5432"), ("HOST_PATRONI_API_PORT", "8008"),
                                                 ("HOST_ETCD_CLIENT_PORT", "2379")))
    mock_api.set_app_nodes(TARGET_APP, [EXTRA_NODES[n].ip for n in TARGET_NODES])
    for n in TARGET_NODES:
        cluster.spawn_fresh_node(n, env_overrides={"APP_NAME": TARGET_APP, "MOVE_FROM": source_app,
                                                   "MOVE_FROM_PORTS": ports, **(extra_env or {})})
    return source_app


def wait_following(cluster) -> None:
    """Until the target runs a standby leader and two replicas."""
    deadline = time.time() + FOLLOW_SECONDS
    roles: dict[str, str] = {}
    while time.time() < deadline:
        roles = {n: (cluster.patroni_status(n) or {}).get("role", "") for n in TARGET_NODES}
        states = {n: (cluster.patroni_status(n) or {}).get("state", "") for n in TARGET_NODES}
        if sorted(roles.values()) == ["replica", "replica", "standby_leader"] and \
                all(s in ("streaming", "running") for s in states.values()):
            return
        time.sleep(5)
    raise AssertionError(f"the target is not following: roles {roles}")


@pytest.mark.timeout(FOLLOW_SECONDS + 900)
def test_a_target_copies_the_source_and_follows_it(cluster, mock_api, pg_password):
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    cluster.exec_sql("CREATE TABLE IF NOT EXISTS move_probe (v int)")
    cluster.exec_sql("INSERT INTO move_probe SELECT generate_series(1, 1000)")
    try:
        deploy_target(cluster, mock_api)
        wait_following(cluster)

        cluster.exec_sql("INSERT INTO move_probe SELECT generate_series(1001, 2000)")
        want = cluster.exec_sql("SELECT count(*), sum(v) FROM move_probe")[0]
        deadline = time.time() + 120
        got: dict[str, str] = {}
        while time.time() < deadline:
            got = {n: _local_sql(cluster, n, "SELECT count(*) || ',' || sum(v) FROM move_probe") for n in TARGET_NODES}
            if all(v == f"{want[0]},{want[1]}" for v in got.values()):
                break
            time.sleep(3)
        assert all(v == f"{want[0]},{want[1]}" for v in got.values()), f"source {want}, target {got}"

        copies = sum(int(cluster._container(n).exec_run(
            ["sh", "-c", "grep -c 'MOVE: copying' /var/log/supervisor/patroni.*.log | awk -F: '{s+=$2} END {print s+0}'"]
        ).output.decode().strip() or 0) for n in TARGET_NODES)
        assert copies == 1, f"{copies} members copied the source; exactly one must"
        assert cluster.wait_for_healthy(expected_members=3, timeout=60), "the source stopped serving"
        assert node_for_member(cluster.get_leader()) in BASE_NODES
    finally:
        remove_target(cluster, "follows")


@pytest.mark.timeout(FOLLOW_SECONDS + 1800)
def test_a_cutover_loses_no_acknowledged_write(cluster, mock_api, pg_password):
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    cluster.exec_sql("CREATE TABLE IF NOT EXISTS move_ledger (v bigint PRIMARY KEY)")
    acknowledged: list[int] = []
    stop = threading.Event()

    def writer() -> None:
        n = 0
        while not stop.is_set():
            n += 1
            for node, cfg in BASE_NODES.items():
                try:
                    with psycopg2.connect(host=cfg.ip, port=PG_PORT, user="postgres", password=pg_password,
                                          dbname="postgres", sslmode="require", connect_timeout=3,
                                          target_session_attrs="read-write") as conn, conn.cursor() as cur:
                        cur.execute("INSERT INTO move_ledger VALUES (%s)", (n,))
                    acknowledged.append(n)
                    break
                except psycopg2.Error:
                    continue
            time.sleep(0.05)

    try:
        deploy_target(cluster, mock_api)
        wait_following(cluster)
        thread = threading.Thread(target=writer, daemon=True)
        thread.start()
        time.sleep(10)
        leader = next(n for n in TARGET_NODES if (cluster.patroni_status(n) or {}).get("role") == "standby_leader")
        result = cluster._container(leader).exec_run(["/app/flux-agent", "move-cutover", f"--confirm={TARGET_APP}"])
        output = result.output.decode(errors="replace")
        stop.set()
        thread.join(timeout=30)
        assert result.exit_code == 0, f"cutover failed:\n{output[-3000:]}"
        assert acknowledged, "the source acknowledged nothing during the cutover: the case proves nothing"

        primary = next((n for n in TARGET_NODES if (cluster.patroni_status(n) or {}).get("role") in ("primary", "master")), None)
        assert primary, "the target has no primary after the cutover"
        present = {int(v) for v in _local_sql(cluster, primary, "SELECT v FROM move_ledger").split()}
        lost = sorted(set(acknowledged) - present)
        assert not lost, f"{len(lost)} acknowledged writes missing on the target: {lost[:20]}"
        in_recovery = {n: _local_sql(cluster, n, "SELECT pg_is_in_recovery()") for n in BASE_NODES}
        assert "t" in in_recovery.values() and all(v in ("t", "") for v in in_recovery.values()), \
            f"the source after the cutover: {in_recovery}"
        inserted = _local_sql(cluster, primary, "INSERT INTO move_ledger VALUES (-1) RETURNING v").splitlines()
        assert inserted[:1] == ["-1"], f"the target's primary does not take writes: {inserted}"
        # The source follows the target: the way back until its owner removes it.
        target_ips = {EXTRA_NODES[n].ip for n in TARGET_NODES}
        deadline = time.time() + 300
        senders: dict[str, str] = {}
        while time.time() < deadline:
            senders = {n: _local_sql(cluster, n, "SELECT coalesce((SELECT sender_host FROM pg_stat_wal_receiver "
                                                 "WHERE status = 'streaming'), '')") for n in BASE_NODES}
            if any(v in target_ips for v in senders.values()):
                break
            time.sleep(5)
        assert any(v in target_ips for v in senders.values()), f"no source member follows the target: {senders}"
        # Until clients repoint, the source's proxy forwards new connections to the target's primary.
        proxy_port = int(_env(cluster, "postgres-node1").get("HOST_PROXY_PORT", "5433"))
        deadline = time.time() + 120
        reached = ""
        while time.time() < deadline and not reached:
            try:
                with psycopg2.connect(host=BASE_NODES["postgres-node1"].ip, port=proxy_port, user="postgres",
                                      password=pg_password, dbname="postgres", sslmode="require",
                                      connect_timeout=5) as conn, conn.cursor() as cur:
                    cur.execute("SELECT host(inet_server_addr()) || ',' || (NOT pg_is_in_recovery())::text")
                    reached = cur.fetchone()[0]
            except psycopg2.Error:
                time.sleep(3)
        assert reached.split(",")[0] in target_ips and reached.endswith(",true"), \
            f"the source's proxy reached {reached!r}, not the target's primary"
    finally:
        stop.set()
        remove_target(cluster, "cutover")


def _target_log_count(cluster, needle: str) -> int:
    total = 0
    for n in TARGET_NODES:
        out = cluster._container(n).exec_run(
            ["sh", "-c", f"cat /var/log/supervisor/patroni.*.log 2>/dev/null | grep -c -- '{needle}' || true"])
        total += int(out.output.decode().strip() or 0)
    return total


@pytest.mark.timeout(1200)
def test_a_target_pinned_to_another_cluster_copies_nothing(cluster, mock_api, pg_password):
    """M10: a target whose pinned identity is not the source's refuses to copy it."""
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    try:
        deploy_target(cluster, mock_api, {"EXPECTED_POSTGRES_SYSTEM_ID": "7658016226426190000"})
        deadline = time.time() + 300
        refused = 0
        while time.time() < deadline and not refused:
            time.sleep(10)
            refused = _target_log_count(cluster, "MOVE COPY REFUSED: the source is cluster")
        assert refused, "the target never refused a source of another identity"
        copied = _target_log_count(cluster, "MOVE: copy of")
        assert copied == 0, f"{copied} target members placed a copy of a cluster they were not pinned to"
        assert all((cluster.patroni_status(n) or {}).get("role") not in ("standby_leader", "replica", "primary")
                   for n in TARGET_NODES), "a target member runs on data it should never have copied"
    finally:
        remove_target(cluster, "refusal")


@pytest.mark.timeout(FOLLOW_SECONDS + 1200)
def test_a_copy_stopped_with_its_copier_is_made_by_another_member(cluster, mock_api, pg_password):
    """M4: the member copying the source is removed mid-copy; once its lease has expired another member copies."""
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    # A copy long enough to be caught in flight.
    cluster.exec_sql("CREATE TABLE IF NOT EXISTS move_bulk AS SELECT g, repeat('x', 1000) AS pad "
                     "FROM generate_series(1, 400000) g")
    try:
        deploy_target(cluster, mock_api)
        deadline = time.time() + 600
        copier = None
        while time.time() < deadline and copier is None:
            time.sleep(1)
            copier = next((n for n in TARGET_NODES if cluster._container(n).exec_run(
                ["sh", "-c", "grep -q 'MOVE: copying' /var/log/supervisor/patroni.*.log"]).exit_code == 0), None)
        assert copier, "no target member began copying the source"
        cluster._container(copier).kill()
        rest = [n for n in TARGET_NODES if n != copier]
        deadline = time.time() + FOLLOW_SECONDS
        roles: dict[str, str] = {}
        while time.time() < deadline:
            roles = {n: (cluster.patroni_status(n) or {}).get("role", "") for n in rest}
            if "standby_leader" in roles.values():
                break
            time.sleep(10)
        assert "standby_leader" in roles.values(), f"no other member took over the copy: {roles}"
        released = sum(int(cluster._container(n).exec_run(
            ["sh", "-c", "grep -c 'released Patroni.s initialize key' /var/log/supervisor/updater.*.log || true"]
        ).output.decode().strip() or 0) for n in rest)
        assert released >= 1, "the copy was taken over without the stranded initialize key being released"
    finally:
        remove_target(cluster, "copier-killed")
