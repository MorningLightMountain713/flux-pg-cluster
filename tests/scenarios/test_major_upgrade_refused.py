"""An upgrade that pg_upgrade --check refuses aborts before anything stops: the
leader checks against the running primary, so no member shuts down and every
member stays on the old major. A table with a reg* column (which pg_upgrade
cannot carry) makes the refusal real, with no test hook."""
from __future__ import annotations

import json
import subprocess
import time

import pytest

from tests.helpers.cluster import BASE_NODES
from tests.helpers.layout import DATA_DIR
from tests.helpers.measure import MeasuredRun
from tests.helpers.shell import sh
from tests.helpers.upgrade import TARGET, upgrade_record


@pytest.fixture(scope="module")
def source_major(request):
    major = request.config.getoption("--postgres-major")
    if int(major) >= int(TARGET):
        pytest.skip(f"run with --postgres-major below {TARGET}")
    return major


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
                record = upgrade_record(cluster)
            except Exception:  # noqa: BLE001
                record = None
            if record and record["step"] in ("aborted", "done", "failed"):
                break
            time.sleep(2)
        run.extra["record"] = record
        assert record and record["step"] == "aborted", f"upgrade ended at {record}"
        assert "pg_upgrade --check (live)" in record.get("error", ""), record
        assert not record.get("stop_lsn"), f"the leader shut down for a refused upgrade: {record}"
        cluster.wait_for_healthy(expected_members=3, timeout=900)
        run.wait_for_writes_after(time.time(), timeout=300)
        run.settle(10)

    for name in BASE_NODES:
        assert cluster.get_pg_system_id(name) == old_id, name
        assert sh(cluster, name, f"cat $({DATA_DIR})/PG_VERSION") == source_major, name
    for result in run.results.values():
        assert not result.lost, f"{result.writer} lost acknowledged writes {result.lost[:20]}"
