"""A major upgrade as a spec update delivers it, and what it leaves."""
from __future__ import annotations

import base64
import json
import os
import subprocess
import time

from tests.helpers.cluster import BASE_NODES
from tests.helpers.dcs import patroni_scope
from tests.helpers.layout import DATA_DIR
from tests.helpers.measure import MeasuredRun
from tests.helpers.shell import sh


TARGET = os.environ.get("TEST_UPGRADE_TARGET", "18")


def upgrade_record(cluster) -> dict | None:
    """The upgrade record, read through the first running member's etcd."""
    node = next(n for n in BASE_NODES if cluster._container(n).status == "running")
    raw = cluster.etcd_cmd(node, "get", "--print-value-only", "/flux-pg/" + patroni_scope(cluster) + "/upgrade",
                           retries=1)
    return json.loads(base64.b64decode(raw)) if raw.strip() else None


def deliver_target(cluster, project_dir, compose_cmd, run, *, image=None) -> None:
    """Recreate every member with POSTGRES_MAJOR=TARGET (and on ``image``, when
    given), one at a time, as a spec update delivers it."""
    override = project_dir / ".pytest_cache" / "upgrade-target.json"
    override.parent.mkdir(exist_ok=True)
    services = {}
    for name in BASE_NODES:
        services[name] = {"environment": {"POSTGRES_MAJOR": TARGET}}
        if image:
            services[name]["image"] = image
    override.write_text(json.dumps({"services": services}))
    command = compose_cmd + ["-f", str(override)]
    for name in BASE_NODES:
        run.timeline.mark("spec update", member=name)
        subprocess.run(command + ["up", "-d", "--no-deps", "--no-build", "--force-recreate", name],
                       cwd=project_dir, check=True, capture_output=True)
        cluster.wait_for_healthy(expected_members=3, timeout=600)


def run_major_upgrade(cluster, project_dir, compose_cmd, pg_password, source_major, *, image, on_record_for=None):
    """Deliver POSTGRES_MAJOR=TARGET to every member, wait for the agents to
    finish the upgrade, and check the result. ``on_record_for(run)``, when
    given, returns the callback that sees every upgrade record read."""
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    old_id = cluster.get_pg_system_id("postgres-node1")
    cluster.exec_sql("CREATE TABLE IF NOT EXISTS upgrade_sentinel (v text)")
    cluster.exec_sql("INSERT INTO upgrade_sentinel VALUES ('before')")

    with MeasuredRun(cluster, pg_password, f"major-upgrade-{source_major}-to-{TARGET}") as run:
        run.settle(10)
        deliver_target(cluster, project_dir, compose_cmd, run, image=image)
        on_record = on_record_for(run) if on_record_for else None
        record = watch_upgrade(cluster, run, on_record=on_record, poll=0.5 if on_record else 2)
        assert record and record["step"] == "done", f"upgrade ended at {record}"
        cluster.wait_for_healthy(expected_members=3, timeout=900)
        run.wait_for_writes_after(time.time(), timeout=300)
        run.settle(10)

    new_id = cluster.get_pg_system_id("postgres-node1")
    assert new_id and new_id != old_id
    for name in BASE_NODES:
        assert cluster.get_pg_system_id(name) == new_id, name
        version = sh(cluster, name, f"cat $({DATA_DIR})/PG_VERSION")
        assert version == TARGET, f"{name} runs PostgreSQL {version}"
        leftovers = sh(cluster, name, f"ls -d /var/lib/postgresql/data/pg{source_major} 2>/dev/null || true")
        assert leftovers == "", f"{name} still holds the old data: {leftovers}"
        history = json.loads(sh(cluster, name, f"cat $({DATA_DIR})/.flux-agent/cluster.json"))
        assert history["system_id"] == new_id and old_id in history.get("lineage", []), history
    assert cluster.exec_sql("SELECT v FROM upgrade_sentinel") == [("before",)]
    for result in run.results.values():
        assert not result.lost, f"{result.writer} lost acknowledged writes {result.lost[:20]}"


def watch_upgrade(cluster, run, *, on_record=None, poll: float = 2, timeout: float = 1800) -> dict | None:
    """Follow the upgrade record until it ends (done, failed or aborted), marking
    each step on the run's timeline; ``on_record(record)`` runs on every read."""
    steps = []
    deadline = time.time() + timeout
    record = None
    while time.time() < deadline:
        try:
            record = upgrade_record(cluster)
        except Exception:  # noqa: BLE001 - etcd is busy mid-upgrade
            record = None
        if record and (not steps or steps[-1] != record["step"]):
            steps.append(record["step"])
            run.timeline.mark("upgrade step", step=record["step"], error=record.get("error", ""))
        if record and on_record:
            on_record(record)
        if record and record["step"] in ("done", "failed", "aborted"):
            break
        time.sleep(poll)
    run.extra.update(steps=steps, record=record)
    return record
