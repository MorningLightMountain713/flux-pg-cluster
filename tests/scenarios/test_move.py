"""A move to a new deployment: a target app copies the source and follows it.

The compose cluster is the source. Three more members form the target app
(its own name, etcd and locations), deployed with MOVE_FROM naming the source:
one of them copies the source's primary, the others clone from it, and every
row the source commits reaches the target, while the source keeps serving.
"""
from __future__ import annotations

import json
import subprocess
import threading
import time

import psycopg2
import pytest

from tests.helpers.cluster import APP_NAME, BASE_NODES, EXTRA_NODES
from tests.helpers.evidence import save_member_logs
from tests.helpers.faults import Link
from tests.helpers.lifecycle import start_new_cluster
from tests.helpers.measure import PG_PORT, node_for_member
from tests.helpers.timeline import RESULTS_DIR
from tests.helpers.waiting import wait_until

TARGET_APP = "pg-target"
TARGET_NODES = ["test-node4", "test-node5", "test-node6"]
FOLLOW_SECONDS = 900


def _env(cluster, node: str) -> dict[str, str]:
    return dict(item.split("=", 1) for item in cluster._container(node).attrs["Config"]["Env"] if "=" in item)


def _local_sql(cluster, node: str, query: str) -> str:
    out = cluster._container(node).exec_run(["psql", "-X", "-At", "-U", "postgres", "-c", query], user="postgres")
    return out.output.decode(errors="replace").strip() if out.exit_code == 0 else ""


def _writing_timeline(cluster, primary: str) -> int:
    """The timeline the primary writes on; pg_control names it only from its next completed checkpoint."""
    return int(_local_sql(cluster, primary, "SELECT substr(pg_walfile_name(pg_current_wal_lsn()), 1, 8)"), 16)


def remove_target(cluster, test_name: str) -> None:
    """Remove the target's members, keeping their logs."""
    target = RESULTS_DIR / f"target-{test_name}-{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}"
    for n in TARGET_NODES:
        try:
            save_member_logs(cluster._container(n), target / n)
        except Exception:  # a member that never started has no logs to keep
            pass
        cluster.remove_fresh_node(n)


def start_target_member(cluster, node: str, extra_env: dict[str, str] | None = None) -> str:
    """Start one member of the target on the volumes it has; returns the source's app name. The spec is the one the
    README asks an owner for: it does not name the source's PostgreSQL identity."""
    env = _env(cluster, "postgres-node1")
    source_app = env.get("APP_NAME") or APP_NAME
    ports = ",".join(env.get(k, d) for k, d in (("HOST_POSTGRES_PORT", "5432"), ("HOST_PATRONI_API_PORT", "8008"),
                                                 ("HOST_ETCD_CLIENT_PORT", "2379")))
    cluster.spawn_fresh_node(node, keep_data=True, env_overrides={
        "APP_NAME": TARGET_APP, "MOVE_FROM": source_app, "MOVE_FROM_PORTS": ports, **(extra_env or {})})
    return source_app


def deploy_target(cluster, mock_api, extra_env: dict[str, str] | None = None) -> str:
    """Deploy the target app's three members, moving from the compose cluster; returns the source's app name."""
    mock_api.set_app_nodes(TARGET_APP, [EXTRA_NODES[n].ip for n in TARGET_NODES])
    return [start_target_member(cluster, n, extra_env) for n in TARGET_NODES][0]


@pytest.fixture
def cut_over_source(cluster, project_dir, compose_cmd):
    """The source for a test that cuts over. After a cutover the source follows the target as its way back, and
    with the target removed it never serves writes again: the next test gets a new source cluster."""
    yield cluster
    subprocess.run(compose_cmd + ["down", "-v", "--remove-orphans"], cwd=project_dir, check=False)
    time.sleep(10)
    start_new_cluster(project_dir, compose_cmd)
    cluster.wait_for_healthy(expected_members=3, timeout=480)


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
            ["sh", "-c", "cat /var/log/supervisor/patroni.*.log | grep -c 'MOVE: copying' || true"]
        ).output.decode().strip() or 0) for n in TARGET_NODES)
        assert copies == 1, f"{copies} members copied the source; exactly one must"
        assert cluster.wait_for_healthy(expected_members=3, timeout=60), "the source stopped serving"
        assert node_for_member(cluster.get_leader()) in BASE_NODES
    finally:
        remove_target(cluster, "follows")


@pytest.mark.timeout(FOLLOW_SECONDS + 1800)
def test_a_cutover_loses_no_acknowledged_write(cut_over_source, mock_api, pg_password):
    cluster = cut_over_source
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

        primary = next((n for n in TARGET_NODES if cluster.runs_as_primary(n)), None)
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
        # Until clients repoint, the source's proxy forwards new connections to the target's primary. A client's own TLS
        # goes there in a tunnel, which PostgreSQL sees at loopback: the server is asked for its name, not its address.
        target_names = {EXTRA_NODES[n].container_name for n in TARGET_NODES}
        proxy_port = int(_env(cluster, "postgres-node1").get("HOST_PROXY_PORT", "5433"))
        deadline = time.time() + 120
        reached = ""
        while time.time() < deadline and not reached:
            try:
                with psycopg2.connect(host=BASE_NODES["postgres-node1"].ip, port=proxy_port, user="postgres",
                                      password=pg_password, dbname="postgres", sslmode="require",
                                      connect_timeout=5) as conn, conn.cursor() as cur:
                    cur.execute("SELECT split_part(pg_read_file('/etc/hostname'), chr(10), 1) || ',' || (NOT pg_is_in_recovery())::text")
                    reached = cur.fetchone()[0]
            except psycopg2.Error:
                time.sleep(3)
        assert reached.split(",")[0] in target_names and reached.endswith(",true"), \
            f"the source's proxy reached {reached!r}, not the target's primary"
    finally:
        stop.set()
        remove_target(cluster, "cutover")


@pytest.mark.timeout(FOLLOW_SECONDS + 2400)
def test_the_source_follows_a_target_redeployed_without_move_from(cut_over_source, mock_api, pg_password):
    """After the cutover the owner takes MOVE_FROM out of the target's spec and its members are redeployed one by
    one, each on its data. The source's members show the source's certificate, and still stream from the target."""
    cluster = cut_over_source
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    cluster.exec_sql("CREATE TABLE IF NOT EXISTS move_ledger (v bigint PRIMARY KEY)")
    target_ips = {EXTRA_NODES[n].ip for n in TARGET_NODES}

    def target_roles() -> dict[str, str]:
        return {n: (cluster.patroni_status(n) or {}).get("role", "") for n in TARGET_NODES}

    def wait_target_serving() -> str:
        deadline = time.time() + 600
        while time.time() < deadline:
            roles, states = target_roles(), {n: (cluster.patroni_status(n) or {}).get("state", "") for n in TARGET_NODES}
            if sorted(r.replace("master", "primary") for r in roles.values()) == ["primary", "replica", "replica"] and \
                    all(s in ("streaming", "running") for s in states.values()):
                return next(n for n, r in roles.items() if r in ("primary", "master"))
            time.sleep(5)
        raise AssertionError(f"the target does not serve: {target_roles()}")

    def followers() -> dict[str, str]:
        return {n: _local_sql(cluster, n, "SELECT coalesce((SELECT sender_host FROM pg_stat_wal_receiver "
                                          "WHERE status = 'streaming'), '')") for n in BASE_NODES}

    try:
        deploy_target(cluster, mock_api)
        wait_following(cluster)
        leader = next(n for n, r in target_roles().items() if r == "standby_leader")
        result = cluster._container(leader).exec_run(["/app/flux-agent", "move-cutover", f"--confirm={TARGET_APP}"])
        assert result.exit_code == 0, f"cutover failed:\n{result.output.decode(errors='replace')[-3000:]}"
        primary = wait_target_serving()
        deadline = time.time() + 300
        while not any(v in target_ips for v in followers().values()):
            assert time.time() < deadline, f"no source member follows the target after the cutover: {followers()}"
            time.sleep(5)

        for n in [m for m in TARGET_NODES if m != primary] + [primary]:
            cluster._container(n).stop(timeout=60)
            cluster.spawn_fresh_node(n, env_overrides={"APP_NAME": TARGET_APP}, keep_data=True)
            primary_now = wait_target_serving()
        assert not any("MOVE_FROM" in _env(cluster, n) for n in TARGET_NODES)

        # Every connection from here on meets a target member that started without MOVE_FROM.
        inserted = _local_sql(cluster, primary_now, "INSERT INTO move_ledger VALUES (-2) RETURNING v").splitlines()
        assert inserted[:1] == ["-2"], f"the redeployed target does not take writes: {inserted}"
        deadline = time.time() + 300
        arrived: dict[str, str] = {}
        while time.time() < deadline:
            arrived = {n: _local_sql(cluster, n, "SELECT v FROM move_ledger WHERE v = -2") for n in BASE_NODES}
            if "-2" in arrived.values() and any(v in target_ips for v in followers().values()):
                break
            time.sleep(5)
        assert "-2" in arrived.values() and any(v in target_ips for v in followers().values()), \
            f"no source member streams from the redeployed target: rows {arrived}, senders {followers()}"
    finally:
        remove_target(cluster, "without-move-from")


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


@pytest.mark.timeout(FOLLOW_SECONDS + 1500)
def test_a_copy_stopped_with_its_copier_is_made_by_another_member(cluster, mock_api, faults, pg_password):
    """M4: once the target's etcd has formed, the member copying the source is removed mid-copy; once its lease
    has expired another member copies."""
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    _bulk(cluster)
    target_ips = [EXTRA_NODES[n].ip for n in TARGET_NODES]
    for cfg in BASE_NODES.values():  # a copy slow enough to be caught in flight
        faults.shape(cfg.container_name, target_ips, Link(rate_mbit=20))
    try:
        deploy_target(cluster, mock_api)
        copier = _wait_for_copier(cluster)
        deadline = time.time() + 300
        voters = 0
        while time.time() < deadline and voters < 3:
            try:
                # The last field names a learner, which has no vote.
                voters = sum(", started," in line and line.endswith(", false")
                             for line in cluster.etcd_cmd(copier, "member", "list", retries=1).splitlines())
            except RuntimeError:
                pass
            time.sleep(2)
        assert voters == 3, "the target's etcd never formed: the case would kill its only member"
        assert cluster._container(copier).exec_run(
            ["sh", "-c", "grep -q 'MOVE: copy of' /var/log/supervisor/patroni.*.log"]).exit_code != 0, \
            "the copy ended before the copier could be removed: the case proves nothing"
        cluster._container(copier).kill()
        for cfg in BASE_NODES.values():
            faults.heal(cfg.container_name)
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
            ["sh", "-c", "cat /var/log/supervisor/updater.*.log | grep -c 'released Patroni.s initialize key' || true"]
        ).output.decode().strip() or 0) for n in rest)
        assert released >= 1, "the copy was taken over without the stranded initialize key being released"
    finally:
        for cfg in BASE_NODES.values():
            faults.heal(cfg.container_name)
        remove_target(cluster, "copier-killed")


def _standby_leader(cluster) -> str:
    return next(n for n in TARGET_NODES if (cluster.patroni_status(n) or {}).get("role") == "standby_leader")


@pytest.mark.timeout(FOLLOW_SECONDS + 2400)
def test_a_cutover_that_cannot_reach_the_tail_gives_the_source_its_writes_back(cluster, mock_api, faults, pg_password):
    """M11: the target is cut off from the source as the source is demoted; past its budget the cutover aborts and
    the source takes writes again."""
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    leader = None
    try:
        deploy_target(cluster, mock_api)
        wait_following(cluster)
        leader = _standby_leader(cluster)
        # The owner's command runs on a replica: only the standby leader's stream is cut, as a lost link would.
        runner = next(n for n in TARGET_NODES if n != leader)
        # A primary that shuts down first sends the rest of its WAL segment. On this link a whole segment takes a minute,
        # so the cut below falls into it.
        switched = cluster.exec_sql("SELECT pg_switch_wal()")[0][0]
        wait_until("the target did not replay the segment before", lambda: _local_sql(
            cluster, leader, f"SELECT pg_last_wal_replay_lsn() >= '{switched}'") == "t")
        for cfg in BASE_NODES.values():
            faults.shape(cfg.container_name, [EXTRA_NODES[leader].ip], TAIL_LINK)
        result: dict = {}

        def cutover() -> None:
            r = cluster._container(runner).exec_run(["/app/flux-agent", "move-cutover", f"--confirm={TARGET_APP}"])
            result.update(code=r.exit_code, output=r.output.decode(errors="replace"))

        thread = threading.Thread(target=cutover, daemon=True)
        thread.start()
        # Cut the target off the moment no source member answers as a primary: the source is demoted.
        deadline = time.time() + 600
        while time.time() < deadline and "f" in {_local_sql(cluster, n, "SELECT pg_is_in_recovery()") for n in BASE_NODES}:
            time.sleep(0.5)
        assert time.time() < deadline, "the cutover never demoted the source"
        faults.partition(EXTRA_NODES[leader].container_name, [cfg.ip for cfg in BASE_NODES.values()])
        thread.join(timeout=1500)
        assert not thread.is_alive(), "the cutover never ended"
        assert result.get("code") != 0, f"the cutover took over without the tail:\\n{result.get('output', '')[-2000:]}"
        assert "aborted" in result.get("output", ""), result.get("output", "")[-2000:]
        cluster.wait_for_healthy(expected_members=3, timeout=600)
        primary = node_for_member(cluster.get_leader())
        assert _local_sql(cluster, primary, "SELECT pg_is_in_recovery()") == "f", "the source takes no writes again"
        assert not any(cluster.runs_as_primary(n) for n in TARGET_NODES), \
            "a target member took over after the abort"
    finally:
        if leader:
            faults.heal(EXTRA_NODES[leader].container_name)
        for cfg in BASE_NODES.values():
            faults.heal(cfg.container_name)
        remove_target(cluster, "abort")


@pytest.mark.timeout(FOLLOW_SECONDS + 1800)
def test_the_target_promotes_above_every_timeline_the_source_used(cut_over_source, mock_api, pg_password):
    """M8: a claim the source holds for a timeline above its own is honoured by the target's promotion."""
    cluster = cut_over_source
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    try:
        deploy_target(cluster, mock_api)
        wait_following(cluster)
        source_primary = node_for_member(cluster.get_leader())
        sysid = cluster.get_pg_system_id(source_primary)
        timeline = _writing_timeline(cluster, source_primary)
        scope = _env(cluster, "postgres-node1").get("PATRONI_SCOPE", "postgres-cluster")
        claimed = timeline + 3  # as a source member that promoted and vanished would leave it
        cluster.etcd_cmd(source_primary, "put", f"/flux-pg/{scope}/timeline/{sysid}/{claimed}", "node-vanished")
        leader = _standby_leader(cluster)
        r = cluster._container(leader).exec_run(["/app/flux-agent", "move-cutover", f"--confirm={TARGET_APP}"])
        assert r.exit_code == 0, r.output.decode(errors="replace")[-2000:]
        # The cutover returns once a target member is out of recovery.
        primary = next(n for n in TARGET_NODES if _local_sql(cluster, n, "SELECT pg_is_in_recovery()") == "f")
        got = _writing_timeline(cluster, primary)
        assert got > claimed, f"the target promoted onto timeline {got}, not above the source's claimed {claimed}"
    finally:
        remove_target(cluster, "claims")


def _set_source_wal_keep(cluster, size: str) -> None:
    primary = node_for_member(cluster.get_leader())
    out = cluster._container(primary).exec_run(
        ["patronictl", "-c", "/etc/patroni/patroni.yml", "edit-config", "--force", "--pg", f"wal_keep_size={size}"],
        user="postgres")
    assert out.exit_code == 0, out.output.decode(errors="replace")
    deadline = time.time() + 120
    while time.time() < deadline and cluster.exec_sql("SHOW wal_keep_size")[0][0] != size:
        time.sleep(1)
    assert cluster.exec_sql("SHOW wal_keep_size")[0][0] == size, f"the source never applied wal_keep_size {size}"


@pytest.mark.timeout(FOLLOW_SECONDS + 1800)
def test_a_target_behind_the_sources_retention_restores_from_the_sources_archives(cluster, mock_api, faults, pg_password):
    """The standby leader is cut off while the source recycles the WAL it needs next; healed, it reads those segments
    from the source members' archives and follows again."""
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    cluster.exec_sql("CREATE TABLE IF NOT EXISTS move_retention (g int, pad text)")
    leader = None
    try:
        deploy_target(cluster, mock_api)
        wait_following(cluster)
        _set_source_wal_keep(cluster, "32MB")
        leader = _standby_leader(cluster)
        faults.partition(EXTRA_NODES[leader].container_name, [cfg.ip for cfg in BASE_NODES.values()])
        received = _local_sql(cluster, leader, "SELECT pg_last_wal_receive_lsn()")
        assert received, "the standby leader reports no received WAL"
        segment = cluster.exec_sql(f"SELECT pg_walfile_name('{received}')")[0][0]
        deadline = time.time() + 900
        while time.time() < deadline:
            cluster.exec_sql("INSERT INTO move_retention SELECT g, repeat('r', 1000) FROM generate_series(1, 20000) g")
            cluster.exec_sql("SELECT pg_switch_wal()")
            cluster.exec_sql("CHECKPOINT")
            if cluster.exec_sql(f"SELECT count(*) FROM pg_ls_waldir() WHERE name = '{segment}'")[0][0] == 0:
                break
        assert cluster.exec_sql(f"SELECT count(*) FROM pg_ls_waldir() WHERE name = '{segment}'")[0][0] == 0, \
            f"the source still holds {segment}: the case proves nothing"
        want = cluster.exec_sql("SELECT count(*) FROM move_retention")[0][0]
        faults.heal(EXTRA_NODES[leader].container_name)

        deadline = time.time() + 600
        got = ""
        while time.time() < deadline and got != str(want):
            got = _local_sql(cluster, leader, "SELECT count(*) FROM move_retention")
            time.sleep(5)
        assert got == str(want), f"the standby leader holds {got} of the source's {want} rows"
        restored = int(cluster._container(leader).exec_run(
            ["sh", "-c", f"cat /var/log/supervisor/patroni.*.log | grep -c 'restored log file \"{segment}\" from archive' "
                         "|| true"]).output.decode().strip() or 0)
        assert restored >= 1, f"the standby leader caught up without restoring {segment} from an archive"
        wait_following(cluster)
    finally:
        if leader:
            faults.heal(EXTRA_NODES[leader].container_name)
        _set_source_wal_keep(cluster, "1GB")
        remove_target(cluster, "retention")


SLOW_LINK = Link(delay_ms=300, rate_mbit=50)
TAIL_LINK = Link(rate_mbit=2)


@pytest.mark.timeout(FOLLOW_SECONDS + 1800)
def test_a_move_over_a_slow_link_loses_nothing(cut_over_source, mock_api, faults, pg_password):
    """M9: every packet from the source to the target crosses 300 ms at 50 Mbit/s; the copy, following and the
    cutover are measured, and the cutover loses no acknowledged write."""
    cluster = cut_over_source
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    cluster.exec_sql("CREATE TABLE IF NOT EXISTS move_ledger (v bigint PRIMARY KEY)")
    target_ips = [EXTRA_NODES[n].ip for n in TARGET_NODES]
    for cfg in BASE_NODES.values():
        faults.shape(cfg.container_name, target_ips, SLOW_LINK)
    acknowledged: list[int] = []
    stop = threading.Event()

    def writer() -> None:
        n = 0
        while not stop.is_set():
            n += 1
            for cfg in BASE_NODES.values():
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

    measured: dict = {"link": vars(SLOW_LINK),
                      "source_bytes": cluster.exec_sql("SELECT pg_database_size('postgres')")[0][0]}
    try:
        started = time.time()
        deploy_target(cluster, mock_api)
        wait_following(cluster)
        measured["copy_and_follow_s"] = round(time.time() - started, 1)
        thread = threading.Thread(target=writer, daemon=True)
        thread.start()
        leader = _standby_leader(cluster)
        lags = []
        for i in range(5):
            marker = -1000 - i
            cluster.exec_sql(f"INSERT INTO move_ledger VALUES ({marker})")
            sent = time.time()
            deadline = sent + 120
            while time.time() < deadline and _local_sql(cluster, leader, f"SELECT count(*) FROM move_ledger WHERE v = {marker}") != "1":
                time.sleep(0.1)
            lags.append(round(time.time() - sent, 2))
            time.sleep(2)
        measured["follow_lag_s"] = lags
        assert max(lags) < 120, f"a row took longer than 120 s to reach the target: {lags}"
        started = time.time()
        result = cluster._container(leader).exec_run(["/app/flux-agent", "move-cutover", f"--confirm={TARGET_APP}"])
        measured["cutover_s"] = round(time.time() - started, 1)
        stop.set()
        thread.join(timeout=30)
        output = result.output.decode(errors="replace")
        assert result.exit_code == 0, f"cutover failed:\n{output[-3000:]}"
        assert acknowledged, "the source acknowledged nothing during the cutover: the case proves nothing"
        primary = next((n for n in TARGET_NODES if cluster.runs_as_primary(n)), None)
        assert primary, "the target has no primary after the cutover"
        present = {int(v) for v in _local_sql(cluster, primary, "SELECT v FROM move_ledger").split()}
        lost = sorted(set(acknowledged) - present)
        measured.update(acknowledged=len(acknowledged), lost=len(lost))
        assert not lost, f"{len(lost)} acknowledged writes missing on the target: {lost[:20]}"
    finally:
        stop.set()
        RESULTS_DIR.mkdir(exist_ok=True)
        (RESULTS_DIR / f"move-slow-link-{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}.json").write_text(
            json.dumps(measured, indent=2))
        for cfg in BASE_NODES.values():
            faults.heal(cfg.container_name)
        remove_target(cluster, "slow-link")


def _wait_for_copier(cluster) -> str:
    deadline = time.time() + 600
    while time.time() < deadline:
        for n in TARGET_NODES:
            if cluster._container(n).exec_run(["sh", "-c", "grep -q 'MOVE: copying' /var/log/supervisor/patroni.*.log"]).exit_code == 0:
                return n
        time.sleep(1)
    raise AssertionError("no target member began copying the source")


def _bulk(cluster) -> None:
    """A copy long enough to be caught in flight."""
    cluster.exec_sql("CREATE TABLE IF NOT EXISTS move_bulk AS SELECT g, repeat('x', 1000) AS pad "
                     "FROM generate_series(1, 400000) g")


@pytest.mark.timeout(FOLLOW_SECONDS + 1200)
def test_a_copier_restarted_mid_copy_leaves_no_half_copy(cluster, mock_api, pg_password):
    """M5: the copier's container restarts mid-copy; it starts without a half copy and the target forms."""
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    _bulk(cluster)
    try:
        deploy_target(cluster, mock_api)
        copier = _wait_for_copier(cluster)
        cluster._container(copier).restart(timeout=0)
        wait_following(cluster)
        refused = sum(int(cluster._container(n).exec_run(
            ["sh", "-c", "cat /var/log/supervisor/patroni.*.log | grep -c 'system ID is invalid\\|data dir for the "
                         "cluster is not empty' || true"]).output.decode().strip() or 0)
            for n in TARGET_NODES)
        assert refused == 0, "a member found a half copy in its data directory"
    finally:
        remove_target(cluster, "copier-restarted")


@pytest.mark.timeout(FOLLOW_SECONDS + 1500)
def test_a_copy_survives_the_source_failing_over(cluster, mock_api, faults, pg_password):
    """M6: the source's primary is killed mid-copy; the copy is made again from the new primary."""
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    _bulk(cluster)
    old = node_for_member(cluster.get_leader())
    try:
        deploy_target(cluster, mock_api)
        _wait_for_copier(cluster)
        faults.kill(BASE_NODES[old].container_name)
        wait_following(cluster)
        want = cluster.exec_sql("SELECT count(*) FROM move_bulk")[0][0]
        leader = _standby_leader(cluster)
        deadline = time.time() + 120
        got = ""
        while time.time() < deadline and got != str(want):
            got = _local_sql(cluster, leader, "SELECT count(*) FROM move_bulk")
            time.sleep(3)
        assert got == str(want), f"the target holds {got} rows of {want}"
    finally:
        cluster.start_node(old)
        remove_target(cluster, "source-failover")


def _roles(cluster) -> dict[str, str]:
    """Each target member's role, for the members whose PostgreSQL runs."""
    out = {}
    for n in TARGET_NODES:
        status = cluster.patroni_status(n) or {}
        if status.get("state") in ("streaming", "running"):
            out[n] = status.get("role", "").replace("master", "primary")
    return out


def _wait_roles(cluster, want: list[str], seconds: int, what: str) -> dict[str, str]:
    deadline = time.time() + seconds
    roles: dict[str, str] = {}
    while time.time() < deadline:
        roles = _roles(cluster)
        if sorted(roles.values()) == want:
            return roles
        time.sleep(3)
    raise AssertionError(f"{what}: roles {roles}")


@pytest.mark.timeout(FOLLOW_SECONDS + 1200)
def test_an_empty_member_joins_a_target_that_follows(cluster, mock_api, pg_password):
    """While the target follows its source, one of its replicas is replaced by a member without data."""
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    source_id = cluster.get_pg_system_id("postgres-node1")
    try:
        deploy_target(cluster, mock_api)
        wait_following(cluster)
        replaced = next(n for n in TARGET_NODES if n != _standby_leader(cluster))
        save_member_logs(cluster._container(replaced), RESULTS_DIR / f"replaced-{replaced}")
        cluster.remove_fresh_node(replaced)
        start_target_member(cluster, replaced)
        _wait_roles(cluster, ["replica", "replica", "standby_leader"], 420, "the empty member did not join the target")
        assert cluster.get_pg_system_id(replaced) == source_id
        cluster.exec_sql("CREATE TABLE IF NOT EXISTS move_joined (v int)")
        cluster.exec_sql("INSERT INTO move_joined VALUES (1)")
        deadline = time.time() + 60
        while _local_sql(cluster, replaced, "SELECT count(*) FROM move_joined") != "1":
            assert time.time() < deadline, "a row of the source did not reach the replaced member"
            time.sleep(2)
    finally:
        remove_target(cluster, "empty-member")


@pytest.mark.timeout(FOLLOW_SECONDS + 2400)
def test_a_target_outlives_its_source(cut_over_source, mock_api, pg_password):
    """After the cutover the owner removes the source app and leaves MOVE_FROM in the target's spec. The target's
    members start again on their data, and one without data joins them."""
    cluster = cut_over_source
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    source_id = cluster.get_pg_system_id("postgres-node1")
    try:
        source_app = deploy_target(cluster, mock_api)
        wait_following(cluster)
        leader = _standby_leader(cluster)
        result = cluster._container(leader).exec_run(["/app/flux-agent", "move-cutover", f"--confirm={TARGET_APP}"])
        assert result.exit_code == 0, f"cutover failed:\n{result.output.decode(errors='replace')[-3000:]}"
        serving = ["primary", "replica", "replica"]
        _wait_roles(cluster, serving, 300, "the target does not serve after the cutover")

        for node in BASE_NODES.values():
            cluster.docker_client.containers.get(node.container_name).stop(timeout=30)
        mock_api.set_app_nodes(source_app, [])

        replicas = [n for n, r in _roles(cluster).items() if r == "replica"]
        cluster._container(replicas[0]).stop(timeout=60)
        start_target_member(cluster, replicas[0])
        _wait_roles(cluster, serving, 240, f"{replicas[0]} did not start on its data without the source")

        cluster.remove_fresh_node(replicas[1])
        start_target_member(cluster, replicas[1])
        _wait_roles(cluster, serving, 420, f"{replicas[1]}, without data, did not join the target without the source")
        assert cluster.get_pg_system_id(replicas[1]) == source_id
    finally:
        remove_target(cluster, "outlives-source")
