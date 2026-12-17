"""An in-place major upgrade, run by the agents once the spec names a higher major.

The cluster is created at ``--postgres-major`` (default 15 here) with the
workload running; each member is then recreated with ``POSTGRES_MAJOR`` set to
the target, as a spec update delivers it. The agents take it from there: a
dump, replicas stopped, pg_upgrade --link on the leader, the new major started,
replicas recloned with one kept on the old data until the rest have.

Afterwards every member runs the target major under one new system identifier,
the old identifier is in the cluster's lineage, no member holds the old data,
and no acknowledged write was lost.
"""
from __future__ import annotations

import base64
import json
import subprocess
import time

import pytest

from tests.helpers.cluster import BASE_NODES
from tests.helpers.layout import DATA_DIR
from tests.helpers.measure import MeasuredRun

TARGET = "18"


@pytest.fixture(scope="module")
def source_major(request):
    major = request.config.getoption("--postgres-major")
    if int(major) >= int(TARGET):
        pytest.skip(f"run with --postgres-major below {TARGET}")
    return major


def _record(cluster) -> dict | None:
    raw = cluster.etcd_cmd("postgres-node1", "get", "--print-value-only", "/flux-pg/" + _scope(cluster) + "/upgrade")
    return json.loads(base64.b64decode(raw)) if raw.strip() else None


def _scope(cluster) -> str:
    env = cluster._container("postgres-node1").attrs["Config"]["Env"]
    for item in env:
        if item.startswith("PATRONI_SCOPE="):
            return item.split("=", 1)[1]
    out = cluster._container("postgres-node1").exec_run(["sh", "-c", ". /etc/cluster_env; echo $PATRONI_SCOPE"])
    return out.output.decode().strip()


def _sh(cluster, node: str, script: str) -> str:
    return cluster._container(node).exec_run(["sh", "-c", script]).output.decode(errors="replace").strip()


@pytest.mark.timeout(3600)
def test_in_place_major_upgrade(cluster, project_dir, compose_cmd, pg_password, source_major):
    run_major_upgrade(cluster, project_dir, compose_cmd, pg_password, source_major, image=None)


def run_major_upgrade(cluster, project_dir, compose_cmd, pg_password, source_major, *, image):
    """Recreate every member with POSTGRES_MAJOR=TARGET (and on ``image``, when
    given), wait for the agents to finish the upgrade, and check the result."""
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    old_id = cluster.get_pg_system_id("postgres-node1")
    cluster.exec_sql("CREATE TABLE IF NOT EXISTS upgrade_sentinel (v text)")
    cluster.exec_sql("INSERT INTO upgrade_sentinel VALUES ('before')")

    override = project_dir / ".pytest_cache" / "upgrade-target.json"
    override.parent.mkdir(exist_ok=True)
    services = {}
    for name in BASE_NODES:
        services[name] = {"environment": {"POSTGRES_MAJOR": TARGET}}
        if image:
            services[name]["image"] = image
    override.write_text(json.dumps({"services": services}))
    command = compose_cmd + ["-f", str(override)]

    with MeasuredRun(cluster, pg_password, f"major-upgrade-{source_major}-to-{TARGET}") as run:
        run.settle(10)
        for name in BASE_NODES:
            run.timeline.mark("spec update", member=name)
            subprocess.run(command + ["up", "-d", "--no-deps", "--no-build", "--force-recreate", name],
                           cwd=project_dir, check=True, capture_output=True)
            cluster.wait_for_healthy(expected_members=3, timeout=600)
        steps = []
        deadline = time.time() + 1800
        record = None
        while time.time() < deadline:
            try:
                record = _record(cluster)
            except Exception:  # noqa: BLE001 - etcd is busy mid-upgrade
                record = None
            if record and (not steps or steps[-1] != record["step"]):
                steps.append(record["step"])
                run.timeline.mark("upgrade step", step=record["step"], error=record.get("error", ""))
            if record and record["step"] in ("done", "failed", "aborted"):
                break
            time.sleep(2)
        run.extra.update(steps=steps, record=record)
        assert record and record["step"] == "done", f"upgrade ended at {record}"
        cluster.wait_for_healthy(expected_members=3, timeout=900)
        run.wait_for_writes_after(time.time(), timeout=300)
        run.settle(10)

    new_id = cluster.get_pg_system_id("postgres-node1")
    assert new_id and new_id != old_id
    for name in BASE_NODES:
        assert cluster.get_pg_system_id(name) == new_id, name
        version = _sh(cluster, name, f"cat $({DATA_DIR})/PG_VERSION")
        assert version == TARGET, f"{name} runs PostgreSQL {version}"
        leftovers = _sh(cluster, name, f"ls -d /var/lib/postgresql/data/pg{source_major} 2>/dev/null || true")
        assert leftovers == "", f"{name} still holds the old data: {leftovers}"
        history = json.loads(_sh(cluster, name, f"cat $({DATA_DIR})/.flux-agent/cluster.json"))
        assert history["system_id"] == new_id and old_id in history.get("lineage", []), history
    assert cluster.exec_sql("SELECT v FROM upgrade_sentinel") == [("before",)]
    for result in run.results.values():
        assert not result.lost, f"{result.writer} lost acknowledged writes {result.lost[:20]}"


@pytest.mark.timeout(3600)
def test_refused_upgrade_restores_the_old_major(cluster, project_dir, compose_cmd, pg_password, source_major):
    """pg_upgrade --check refuses a table with a reg* column; the upgrade aborts
    before linking and every member runs the old major again, nothing lost."""
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    old_id = cluster.get_pg_system_id("postgres-node1")
    cluster.exec_sql("CREATE TABLE IF NOT EXISTS upgrade_blocker (f regproc)")

    override = project_dir / ".pytest_cache" / "upgrade-target.json"
    override.parent.mkdir(exist_ok=True)
    override.write_text(json.dumps({"services": {name: {"environment": {"POSTGRES_MAJOR": TARGET}} for name in BASE_NODES}}))
    command = compose_cmd + ["-f", str(override)]

    with MeasuredRun(cluster, pg_password, f"major-upgrade-refused-{source_major}-to-{TARGET}") as run:
        run.settle(10)
        for name in BASE_NODES:
            subprocess.run(command + ["up", "-d", "--no-deps", "--no-build", "--force-recreate", name],
                           cwd=project_dir, check=True, capture_output=True)
            cluster.wait_for_healthy(expected_members=3, timeout=600)
        deadline, record = time.time() + 1200, None
        while time.time() < deadline:
            try:
                record = _record(cluster)
            except Exception:  # noqa: BLE001
                record = None
            if record and record["step"] in ("aborted", "done", "failed"):
                break
            time.sleep(2)
        run.extra["record"] = record
        assert record and record["step"] == "aborted", f"upgrade ended at {record}"
        assert "pg_upgrade --check" in record.get("error", ""), record
        cluster.wait_for_healthy(expected_members=3, timeout=900)
        run.wait_for_writes_after(time.time(), timeout=300)
        run.settle(10)

    for name in BASE_NODES:
        assert cluster.get_pg_system_id(name) == old_id, name
        assert _sh(cluster, name, f"cat $({DATA_DIR})/PG_VERSION") == source_major, name
    for result in run.results.values():
        assert not result.lost, f"{result.writer} lost acknowledged writes {result.lost[:20]}"
