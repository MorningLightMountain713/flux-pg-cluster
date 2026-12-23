"""A changed spec changes a running cluster, once every member runs it.

FluxOS gives the members a new spec one after another. While they differ the
cluster keeps the settings it has; when the last member runs the new spec the
cluster takes it, the leader key's ttl among them, up and down again, without a
failover and without a lost write. Timers Patroni cannot run with change nothing.
"""
from __future__ import annotations

import json
import subprocess
import time

import pytest

from tests.helpers.cluster import BASE_NODES
from tests.helpers.measure import MeasuredRun, node_for_member

OLD = {"PATRONI_TTL": "30", "PATRONI_LOOP_WAIT": "5", "PATRONI_RETRY_TIMEOUT": "12", "PATRONI_MAXIMUM_LAG_ON_FAILOVER": "33554432",
       "PATRONI_PRIMARY_STOP_TIMEOUT": "300", "PATRONI_SYNCHRONOUS_MODE": "quorum"}
NEW = {"PATRONI_TTL": "50", "PATRONI_LOOP_WAIT": "8", "PATRONI_RETRY_TIMEOUT": "20", "PATRONI_MAXIMUM_LAG_ON_FAILOVER": "1048576",
       "PATRONI_PRIMARY_STOP_TIMEOUT": "120", "PATRONI_SYNCHRONOUS_MODE": "on"}
IMPOSSIBLE = OLD | {"PATRONI_RETRY_TIMEOUT": "25"}
LIVE = {"ttl": "PATRONI_TTL", "loop_wait": "PATRONI_LOOP_WAIT", "retry_timeout": "PATRONI_RETRY_TIMEOUT",
        "maximum_lag_on_failover": "PATRONI_MAXIMUM_LAG_ON_FAILOVER", "primary_stop_timeout": "PATRONI_PRIMARY_STOP_TIMEOUT"}


@pytest.fixture(scope="module")
def running_cluster(project_dir, compose_cmd, built_image):
    from tests.helpers.lifecycle import start_new_cluster
    previous = compose_cmd[:]
    override = project_dir / ".pytest_cache" / "spec-change.json"
    override.parent.mkdir(exist_ok=True)
    override.write_text(json.dumps({"services": {name: {"environment": dict(OLD)} for name in BASE_NODES}}))
    compose_cmd[:] = previous + ["-f", str(override)]
    try:
        subprocess.run(compose_cmd + ["down", "-v", "--remove-orphans"], cwd=project_dir, check=True)
        start_new_cluster(project_dir, compose_cmd)
        yield override
    finally:
        subprocess.run(compose_cmd + ["down", "-v", "--remove-orphans"], cwd=project_dir, check=False)
        compose_cmd[:] = previous


def _live(cluster) -> dict:
    out = cluster._container("postgres-node1").exec_run(["curl", "-sk", "-m", "5", "https://127.0.0.1:8008/config"]).output
    try:
        config = json.loads(out)
    except ValueError:
        return {}
    return {key: str(config.get(key)) for key in LIVE} | {"synchronous_mode": config.get("synchronous_mode")}


def _of(spec: dict) -> dict:
    return {key: spec[env] for key, env in LIVE.items()} | {
        "synchronous_mode": {"quorum": "quorum", "on": True}[spec["PATRONI_SYNCHRONOUS_MODE"]]}


@pytest.mark.timeout(3600)
def test_the_cluster_takes_a_new_spec_once_every_member_runs_it(cluster, project_dir, compose_cmd, running_cluster, pg_password):
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    deadline = time.time() + 120
    while _live(cluster) != _of(OLD):
        assert time.time() < deadline, f"the cluster did not start on its spec: {_live(cluster)}"
        time.sleep(3)

    def give(names, spec: dict) -> None:
        document = json.loads(running_cluster.read_text())
        for name in names:
            document["services"][name]["environment"] = dict(spec)
        running_cluster.write_text(json.dumps(document))
        subprocess.run(compose_cmd + ["up", "-d", "--no-deps", "--no-build", "--force-recreate", *names],
                       cwd=project_dir, check=True, capture_output=True)
        cluster.wait_for_healthy(expected_members=3, timeout=600)

    def replicas_first() -> list[str]:
        primary = node_for_member(cluster.get_leader())
        return [n for n in BASE_NODES if n != primary] + [primary]

    with MeasuredRun(cluster, pg_password, "spec-change") as run:
        run.settle(5)
        for before, spec in ((OLD, NEW), (NEW, OLD)):
            order = replicas_first()
            for name in order[:-1]:
                give([name], spec)
                run.timeline.mark("runs the new spec", member=name)
                time.sleep(25)  # several cycles of every agent
                assert _live(cluster) == _of(before), f"the cluster left its settings while {order[-1]} ran the old spec"
            give([order[-1]], spec)
            t = run.timeline.mark("the last member runs the new spec", member=order[-1])
            leader = cluster.get_leader()
            deadline = time.time() + 120
            while _live(cluster) != _of(spec):
                assert time.time() < deadline, f"the cluster never took the spec: {_live(cluster)}, want {_of(spec)}"
                time.sleep(2)
            run.timeline.mark("the cluster runs the new spec", after=round(time.time() - t, 1))
            time.sleep(75)  # past both ttls
            assert cluster.get_leader() == leader, "the change of settings moved the primary"
        run.wait_for_writes_after(time.time(), timeout=60)
    for result in run.results.values():
        assert not result.lost, f"{result.writer} lost acknowledged writes {result.lost[:20]}"

    give(list(BASE_NODES), IMPOSSIBLE)
    time.sleep(40)
    assert _live(cluster) == _of(OLD), "timers Patroni cannot run with were applied"
    said = cluster._container("postgres-node1").exec_run(["sh", "-c", "cat /var/log/supervisor/updater.*.log"]).output.decode()
    assert "PATRONI_LOOP_WAIT 5 + 2 x PATRONI_RETRY_TIMEOUT 25 is more than PATRONI_TTL 30" in said, "nothing tells the owner why"
