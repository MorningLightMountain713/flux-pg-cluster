"""An in-place major upgrade whose leader is killed part way.

Before the leader has shut PostgreSQL down cleanly, its restarted data cannot
seal the old cluster: the upgrade aborts and every member runs the old major
again. Once it has recorded its shutdown checkpoint (StopLSN), a restart
resumes the upgrade to the end, also while the new major's directory is built
beside the old one. Once it has begun linking, the upgrade fails:
nothing starts, failover stays paused, and the kept replica holds every write
the leader acknowledged, which a throwaway server on a copy of its data shows.

Many tables make pg_upgrade's schema restore, inside the linking step, long
enough to kill the leader in it.
"""
from __future__ import annotations

import json
import subprocess
import time
from pathlib import Path

import pytest

from tests.helpers.cluster import BASE_NODES, ClusterManager, MOCK_API_URL
from tests.helpers.dcs import patroni_scope
from tests.helpers.layout import DATA_DIR
from tests.helpers.lifecycle import start_new_cluster
from tests.helpers.measure import MeasuredRun, member_name, node_for_member
from tests.helpers.mock_api import MockApiClient
from tests.helpers.shell import sh
from tests.helpers.upgrade import deliver_target, run_major_upgrade, TARGET, upgrade_record, watch_upgrade
from tests.helpers.workload import TABLE, _analyse

SCHEMA_TABLES = 3000
VERIFY_DIR = "/tmp/flux-verify-kept"
VERIFY_PORT = 5499


# Every case starts from a new cluster at the source major: an aborted upgrade
# holds the next one for six hours and a finished one leaves the target major,
# so these fixtures are per test rather than per module.
@pytest.fixture
def running_cluster(project_dir, compose_cmd, built_image):
    subprocess.run(compose_cmd + ["down", "-v", "--remove-orphans"], cwd=project_dir, check=True)
    start_new_cluster(project_dir, compose_cmd)
    yield
    subprocess.run(compose_cmd + ["down", "-v", "--remove-orphans"], cwd=project_dir, check=False)


@pytest.fixture
def cluster(source_major, running_cluster, docker_client):
    manager = ClusterManager(docker_client)
    manager.wait_for_healthy(expected_members=3, timeout=480)
    assert upgrade_record(manager) is None, "a new cluster carries an upgrade record"
    for name in BASE_NODES:
        assert sh(manager, name, f"cat $({DATA_DIR})/PG_VERSION") == source_major, name
    yield manager
    manager.cleanup_dynamic()


@pytest.fixture
def mock_api(running_cluster):
    api = MockApiClient(MOCK_API_URL)
    deadline = time.time() + 60
    while not api.health():
        if time.time() > deadline:
            raise TimeoutError("the mock Flux API did not start")
        time.sleep(1)
    return api


@pytest.fixture(scope="module")
def source_major(request):
    major = request.config.getoption("--postgres-major")
    if int(major) >= int(TARGET):
        pytest.skip(f"run with --postgres-major below {TARGET}")
    return major


class KillLeaderOnce:
    """Kill the upgrade's leader container the first time ``when(record)``
    holds, and start it again ``down`` seconds later."""

    def __init__(self, faults, run, when, down: float = 5):
        self.faults, self.run, self.when, self.down = faults, run, when, down
        self.killed: dict | None = None

    def __call__(self, record: dict) -> None:
        if self.killed is not None or not self.when(record):
            return
        container = BASE_NODES[node_for_member(record["leader"])].container_name
        self.run.timeline.mark("fault", action="docker kill", member=record["leader"], step=record["step"])
        self.faults.kill(container)
        self.killed = dict(record)
        self.run.extra["killed_at"] = self.killed
        time.sleep(self.down)
        self.faults.start(container)


def _dcs_paused(cluster) -> bool:
    node = next(n for n in BASE_NODES if cluster._container(n).status == "running")
    raw = cluster.etcd_cmd(node, "get", "--print-value-only", f"/patroni/{patroni_scope(cluster)}/config", retries=1)
    return bool(raw.strip()) and json.loads(raw).get("pause") is True


def _rows_in_copy(cluster, node: str, major: str) -> dict[str, set[int]]:
    """Start a throwaway server on a copy of ``node``'s stopped data and read
    the workload's rows from it."""
    bin_dir = f"/usr/lib/postgresql/{major}/bin"
    options = (f"-p {VERIFY_PORT} -c listen_addresses='' -c unix_socket_directories=/tmp -c archive_mode=off "
               f"-c hba_file={VERIFY_DIR}/pg_hba.conf -c ident_file={VERIFY_DIR}/pg_ident.conf")
    script = (
        f"set -e; rm -rf {VERIFY_DIR}; cp -a $({DATA_DIR}) {VERIFY_DIR}; "
        f"rm -f {VERIFY_DIR}/standby.signal {VERIFY_DIR}/recovery.signal {VERIFY_DIR}/postmaster.pid; "
        f"{bin_dir}/pg_ctl -D {VERIFY_DIR} -o \"{options}\" -w -t 120 -l {VERIFY_DIR}.log start >/dev/null; "
        f"{bin_dir}/psql -X -h /tmp -p {VERIFY_PORT} -d postgres -At -F, -c 'SELECT writer, seq FROM {TABLE}'; "
        f"{bin_dir}/pg_ctl -D {VERIFY_DIR} -m fast -w stop >/dev/null; rm -rf {VERIFY_DIR} {VERIFY_DIR}.log"
    )
    result = cluster._container(node).exec_run(["sh", "-c", script], user="postgres")
    output = result.output.decode(errors="replace")
    assert result.exit_code == 0, output[-2000:]
    present: dict[str, set[int]] = {}
    for line in output.splitlines():
        writer, _, seq = line.partition(",")
        if seq.isdigit():
            present.setdefault(writer, set()).add(int(seq))
    return present


@pytest.mark.timeout(3600)
def test_leader_killed_before_it_seals_aborts_to_the_old_major(
        cluster, faults, project_dir, compose_cmd, pg_password, source_major):
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    old_id = cluster.get_pg_system_id("postgres-node1")
    with MeasuredRun(cluster, pg_password, f"major-upgrade-killed-stopping-{source_major}-to-{TARGET}") as run:
        run.settle(10)
        deliver_target(cluster, project_dir, compose_cmd, run)
        kill = KillLeaderOnce(faults, run, lambda r: r["step"] == "stopping" and not r.get("stop_lsn"))
        record = watch_upgrade(cluster, run, on_record=kill, poll=0.5)
        assert kill.killed, f"the leader was never seen before it sealed: {record}"
        assert record and record["step"] == "aborted", f"upgrade ended at {record}"
        assert "not shut down cleanly" in record.get("error", ""), record
        cluster.wait_for_healthy(expected_members=3, timeout=900)
        run.wait_for_writes_after(time.time(), timeout=300)
        run.settle(10)

    assert not _dcs_paused(cluster), "an aborted upgrade resumes failover"
    for name in BASE_NODES:
        assert cluster.get_pg_system_id(name) == old_id, name
        assert sh(cluster, name, f"cat $({DATA_DIR})/PG_VERSION") == source_major, name
    for result in run.results.values():
        assert not result.lost, f"{result.writer} lost acknowledged writes {result.lost[:20]}"


def _recreate_with_target(project_dir, compose_cmd, names) -> None:
    override = Path(project_dir) / ".pytest_cache" / "upgrade-target.json"
    override.parent.mkdir(exist_ok=True)
    override.write_text(json.dumps({"services": {n: {"environment": {"POSTGRES_MAJOR": TARGET}} for n in names}}))
    for name in names:
        subprocess.run(compose_cmd + ["-f", str(override), "up", "-d", "--no-deps", "--no-build", "--force-recreate", name],
                       cwd=project_dir, check=True, capture_output=True)


@pytest.mark.timeout(3600)
def test_upgrade_waits_until_every_member_spec_asks_for_it(
        cluster, project_dir, compose_cmd, pg_password, source_major):
    """A spec update reaches members one at a time; the primary's member
    carrying the target while the others do not yet must not begin it."""
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    first = node_for_member(cluster.get_leader())
    _recreate_with_target(project_dir, compose_cmd, [first])
    cluster.wait_for_healthy(expected_members=3, timeout=600)
    # Under quorum commit Patroni switches over only to a member /sync names.
    candidate = member_name(BASE_NODES[first].ip)
    deadline = time.time() + 300
    while (leader := cluster.get_leader()) is None or node_for_member(leader) != first:
        assert time.time() < deadline, "the member carrying the target never became the primary"
        if leader is not None and candidate in cluster.synchronous_standbys():
            cluster._container(node_for_member(leader)).exec_run(
                ["patronictl", "-c", "/etc/patroni/patroni.yml", "switchover", "--leader", leader,
                 "--candidate", candidate, "--force"], user="postgres")
        time.sleep(5)
    cluster.wait_for_healthy(expected_members=3, timeout=300)
    assert node_for_member(cluster.get_leader()) == first, "the member carrying the target is not the primary"

    deadline = time.time() + 90
    while time.time() < deadline:
        assert upgrade_record(cluster) is None, "the upgrade began before every member's spec asked for it"
        time.sleep(5)
    # Held by the rule, not by anything else: the cluster stayed healthy and
    # the primary's agent named the members whose spec lacks the target.
    cluster.wait_for_healthy(expected_members=3, timeout=60)
    log = sh(cluster, first, "cat /var/log/supervisor/updater.out.log")
    assert "spec does not yet ask for PostgreSQL" in log, log[-2000:]

    others = [n for n in BASE_NODES if n != first]
    with MeasuredRun(cluster, pg_password, f"major-upgrade-staggered-{source_major}-to-{TARGET}") as run:
        run.settle(10)
        _recreate_with_target(project_dir, compose_cmd, others)
        record = watch_upgrade(cluster, run)
        assert record and record["step"] == "done", f"upgrade ended at {record}"
        cluster.wait_for_healthy(expected_members=3, timeout=900)
        run.wait_for_writes_after(time.time(), timeout=300)
        run.settle(10)
    for name in BASE_NODES:
        assert sh(cluster, name, f"cat $({DATA_DIR})/PG_VERSION") == TARGET, name
    for result in run.results.values():
        assert not result.lost, f"{result.writer} lost acknowledged writes {result.lost[:20]}"


@pytest.mark.timeout(3600)
def test_replica_restarted_before_the_seal_aborts_at_once(
        cluster, faults, project_dir, compose_cmd, pg_password, source_major):
    """A replica restarted while the leader pauses failover misses the WAL up
    to StopLSN and its Patroni is held for the step, so it can never replay
    StopLSN: the upgrade aborts as soon as it says so."""
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    old_id = cluster.get_pg_system_id("postgres-node1")
    restarted: dict = {}
    with MeasuredRun(cluster, pg_password, f"major-upgrade-replica-restarted-{source_major}-to-{TARGET}") as run:
        run.settle(10)
        deliver_target(cluster, project_dir, compose_cmd, run)

        def restart_a_replica(record):
            if restarted or record["step"] != "stopping" or record.get("stop_lsn"):
                return
            node = next(n for n in BASE_NODES if member_name(BASE_NODES[n].ip) != record["leader"])
            container = BASE_NODES[node].container_name
            run.timeline.mark("fault", action="docker kill and start", member=member_name(BASE_NODES[node].ip))
            faults.kill(container)
            time.sleep(5)
            faults.start(container)
            restarted.update(node=node, member=member_name(BASE_NODES[node].ip), at=time.time())

        record = watch_upgrade(cluster, run, on_record=restart_a_replica, poll=0.5)
        assert restarted, f"no replica was restarted before the seal: {record}"
        aborted_at = time.time()
        assert record and record["step"] == "aborted", f"upgrade ended at {record}"
        assert restarted["member"] in record.get("error", "") and "cannot replay" in record["error"], record
        assert aborted_at - restarted["at"] <= 120, f"aborted {aborted_at - restarted['at']:.0f}s after the restart"
        cluster.wait_for_healthy(expected_members=3, timeout=900)
        run.wait_for_writes_after(time.time(), timeout=300)
        run.settle(10)

    assert not _dcs_paused(cluster), "an aborted upgrade resumes failover"
    for name in BASE_NODES:
        assert cluster.get_pg_system_id(name) == old_id, name
        assert sh(cluster, name, f"cat $({DATA_DIR})/PG_VERSION") == source_major, name
    for result in run.results.values():
        assert not result.lost, f"{result.writer} lost acknowledged writes {result.lost[:20]}"


@pytest.mark.timeout(3600)
def test_leader_killed_after_it_sealed_resumes_the_upgrade(
        cluster, faults, project_dir, compose_cmd, pg_password, source_major):
    kills: list[KillLeaderOnce] = []

    def on_record_for(run):
        kills.append(KillLeaderOnce(faults, run, lambda r: r["step"] == "stopping" and bool(r.get("stop_lsn"))))
        return kills[-1]

    run_major_upgrade(cluster, project_dir, compose_cmd, pg_password, source_major, image=None,
                      on_record_for=on_record_for)
    assert kills and kills[0].killed, "the leader was never seen sealed"
    assert not _dcs_paused(cluster), "a finished upgrade resumes failover"


@pytest.mark.timeout(3600)
def test_leader_killed_while_checking_the_new_major_resumes_the_upgrade(
        cluster, faults, project_dir, compose_cmd, pg_password, source_major):
    """After the seal the leader builds the new major's directory beside the
    old one and checks it; a restart then finds the old one active and redoes
    the step."""
    kills: list[KillLeaderOnce] = []

    def new_major_present(record) -> bool:
        if record["step"] != "stopping" or not record.get("stop_lsn"):
            return False
        node = node_for_member(record["leader"])
        return sh(cluster, node, f"test -f /var/lib/postgresql/data/pg{TARGET}/PG_VERSION && echo yes") == "yes"

    def on_record_for(run):
        kills.append(KillLeaderOnce(faults, run, new_major_present))
        return kills[-1]

    run_major_upgrade(cluster, project_dir, compose_cmd, pg_password, source_major, image=None,
                      on_record_for=on_record_for)
    assert kills and kills[0].killed, "the leader was never seen building the new major"


@pytest.mark.timeout(3600)
def test_leader_killed_while_linking_fails_safe(
        cluster, faults, project_dir, compose_cmd, pg_password, source_major):
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    old_id = cluster.get_pg_system_id("postgres-node1")
    cluster.exec_sql(
        f"DO $$ BEGIN FOR i IN 1..{SCHEMA_TABLES} LOOP "
        "EXECUTE format('CREATE TABLE IF NOT EXISTS schema_load_%s (id int primary key, v text)', i); "
        "END LOOP; END $$")

    # The cluster stays down, so the workload's rows are read from the kept
    # replica's data rather than through the cluster.
    run = MeasuredRun(cluster, pg_password, f"major-upgrade-killed-linking-{source_major}-to-{TARGET}")
    run.__enter__()
    try:
        run.settle(10)
        deliver_target(cluster, project_dir, compose_cmd, run)
        kill = KillLeaderOnce(faults, run, lambda r: r["step"] == "upgrading")
        record = watch_upgrade(cluster, run, on_record=kill, poll=0.5)
        run.extra["record"] = record
    finally:
        run.timeline.mark("workload stopping")
        run.workload.stop()
        run.timeline.stop()
    assert kill.killed, f"the leader was never seen linking: {record}"
    assert record and record["step"] == "failed", f"upgrade ended at {record}"

    time.sleep(60)
    for name in BASE_NODES:
        assert cluster.patroni_status(name) is None, f"{name}'s Patroni started after a failed upgrade"
    assert _dcs_paused(cluster), "a failed upgrade keeps failover paused"

    keep = node_for_member(record["keep"])
    assert sh(cluster, keep, f"cat $({DATA_DIR})/PG_VERSION") == source_major, keep
    control = sh(cluster, keep, f"/usr/lib/postgresql/{source_major}/bin/pg_controldata $({DATA_DIR})")
    fields = {k.strip(): v.strip() for k, _, v in (line.partition(":") for line in control.splitlines())}
    assert fields.get("Database system identifier") == old_id, control
    present = _rows_in_copy(cluster, keep, source_major)
    run.results = {name: _analyse(writer.ops, present.get(name, set())) for name, writer in run.workload.writers.items()}
    run.path = run.timeline.report(run.name, results=run.results, **run.extra)
    print(f"\n[{run.name}] report {run.path}")
    for result in run.results.values():
        print(f"[{run.name}] {result.writer}: lost={len(result.lost)} acked={result.acknowledged}/{result.attempted}")
        assert not result.lost, f"the kept replica lacks {result.writer}'s acknowledged writes {result.lost[:20]}"
