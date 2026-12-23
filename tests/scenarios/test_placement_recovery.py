"""Recovery from one surviving placement after a mixed-version rollout."""

import json
import subprocess

import psycopg2
import pytest
import requests

from tests.helpers.layout import DATA_DIR, MOUNT, NO_CLUSTER
from tests.helpers.cluster import BASE_NODES, EXTRA_NODES
from tests.helpers.lifecycle import start_new_cluster
from tests.helpers.waiting import wait_until


COHORT = "/var/lib/etcd/.flux-placement-cohort.json"
RETIRED = "$(" + DATA_DIR + ")/.flux-agent/placement-retired"


@pytest.fixture(scope="module")
def rolling_spec(project_dir, compose_cmd, rollout_images):
    old_id, _ = rollout_images
    override = project_dir / ".pytest_cache" / "placement-rollout.json"
    override.parent.mkdir(exist_ok=True)
    spec = {"services": {name: {
        "image": old_id,
        # The spec of a deployment on that image: the setting under the name that image reads, which is a former name
        # of REPLACE_LOST_MAJORITY for the image the cluster is rolled onto.
        "environment": {"FLUX_PLACEMENT_RECOVERY": "true"},
    } for name in BASE_NODES}}
    override.write_text(json.dumps(spec))
    return override, spec


@pytest.fixture(scope="module")
def running_cluster(project_dir, compose_cmd, built_image, rolling_spec):
    override, _ = rolling_spec
    previous = compose_cmd[:]
    compose_cmd[:] = previous + ["-f", str(override)]
    try:
        subprocess.run(compose_cmd + ["down", "-v", "--remove-orphans"], cwd=project_dir, check=True)
        start_new_cluster(project_dir, compose_cmd)
        yield
    finally:
        subprocess.run(compose_cmd + ["down", "-v", "--remove-orphans"], cwd=project_dir, check=True)
        compose_cmd[:] = previous


def client_view(mock_api, ip, ips):
    path = f"{mock_api.base_url}/admin/client-nodes/{ip}"
    if ips is None:
        requests.delete(path, timeout=10).raise_for_status()
    else:
        requests.put(path, json={"nodes": [{"ip": entry} for entry in ips]}, timeout=10).raise_for_status()


@pytest.mark.timeout(1800)
def test_rollout_then_automatic_majority_replacement(cluster, mock_api, project_dir, compose_cmd,
                                                      rollout_images, rolling_spec, pg_password, request):
    _, new_image = rollout_images
    override, spec = rolling_spec
    names = list(BASE_NODES)
    initial_ips = [BASE_NODES[name].ip for name in names]
    system_id = cluster.get_pg_system_id(names[0])
    cluster.exec_sql("CREATE TABLE placement_sentinel (value text)")
    cluster.exec_sql("INSERT INTO placement_sentinel VALUES ('retained')")
    # The image deployments run today arms the guard where the spec opts in:
    # every old member records the voting membership before the rollout.
    for name in names:
        wait_until(f"{name} on the old image never recorded the voting membership",
                   lambda: cluster._container(name).exec_run(["test", "-s", COHORT]).exit_code == 0)

    for i, name in enumerate(names):
        spec["services"][name]["image"] = new_image
        override.write_text(json.dumps(spec))
        subprocess.run(compose_cmd + ["up", "-d", "--no-deps", "--no-build",
                                      "--force-recreate", name], cwd=project_dir, check=True)
        cluster.wait_for_healthy(timeout=240)
        assert cluster.wait_for_pg_system_id(name) == system_id
        assert cluster.exec_sql("SELECT value FROM placement_sentinel") == [("retained",)]
        if i < len(names) - 1:
            # Mixed images keep the recorded membership.
            assert cluster._container(names[0]).exec_run(["test", "-s", COHORT]).exit_code == 0
        if i == 0:
            # One API reader has only a partial location list during the rollout.
            client_view(mock_api, initial_ips[0], initial_ips[:2])
            first_start = cluster._container(names[0]).attrs["State"]["StartedAt"]

    assert cluster._container(names[0]).attrs["State"]["StartedAt"] == first_start
    client_view(mock_api, initial_ips[0], None)
    wait_until("survivor did not record the fully upgraded voting membership",
               lambda: cluster._container(names[0]).exec_run(["test", "-s", COHORT]).exit_code == 0)

    # The members move their data off the volume's root while everything else on them goes on running.
    wait_until("not every member moved its data into the versioned layout",
               lambda: all(cluster.data_dir(name) != MOUNT for name in names), timeout=600)
    cluster.wait_for_healthy(timeout=240)

    # Retire the current primary so both sessions can write before delisting.
    # Keep the same sessions open to detect stale pooled connections.
    leader = cluster.get_leader()
    primary = next(name for name in names if "node-" + BASE_NODES[name].ip.replace(".", "-") == leader)
    primary_ip = BASE_NODES[primary].ip
    survivor_name = next(name for name in names if name != primary)
    former_names = [name for name in names if name != survivor_name]
    former_ip = BASE_NODES[next(name for name in former_names if name != primary)].ip
    wait_until("selected survivor did not record the fully upgraded voting membership",
               lambda: cluster._container(survivor_name).exec_run(["test", "-s", COHORT]).exit_code == 0)
    sessions = []
    for port in (5432, 5433):
        conn = psycopg2.connect(host=primary_ip, port=port, dbname="postgres", user="postgres",
                                password=pg_password, connect_timeout=5, sslmode="require",
                                options="-c statement_timeout=5000")
        request.addfinalizer(conn.close)
        conn.autocommit = True
        sessions.append(conn)
        with conn.cursor() as cur:
            cur.execute("UPDATE placement_sentinel SET value = value")
            assert cur.rowcount == 1

    replacements = ["test-node4", "test-node5"]
    fresh_ips = [EXTRA_NODES[name].ip for name in replacements]
    current = [BASE_NODES[survivor_name].ip, *fresh_ips]
    mock_api.set_nodes(current)
    # The first replacement temporarily sees a complete but conflicting API view.
    client_view(mock_api, fresh_ips[0], [current[0], former_ip, fresh_ips[0]])

    def members_fenced(removed):
        for name in removed:
            container = cluster._container(name)
            container.reload()
            if container.status == "running":
                # With restart enabled, the fenced container can be running
                # with only the placement guard and no PostgreSQL or etcd.
                checks = container.exec_run(["sh", "-ec",
                    f"test -s {RETIRED}; "
                    "! netstat -lnt | grep -Eq '[:.](5432|2379)[[:space:]]'"])
                if checks.exit_code != 0:
                    return False
            elif container.status not in {"exited", "restarting"}:
                return False
        return True

    wait_until("removed placements retained service eligibility",
               lambda: members_fenced(former_names))
    for conn in sessions:
        with pytest.raises(psycopg2.OperationalError):
            with conn.cursor() as cur:
                cur.execute("UPDATE placement_sentinel SET value = 'old writer'")
        assert conn.closed, "delisting left an established PostgreSQL session open"
    print("Delisting closed both established write sessions before starting replacements.", flush=True)

    # Do not let new learners join while the old quorum is still available.
    # This forces the actual two-voter loss rather than ordinary replacement.
    for name in replacements:
        cluster.spawn_fresh_node(name, unset_env=("EXPECTED_POSTGRES_SYSTEM_ID",))
    survivor = cluster._container(survivor_name)
    wait_until("expected the conflicting Flux view to block majority recovery",
               lambda: b"lacks matching placement" in survivor.exec_run(
        ["tail", "-n", "150", "/var/log/supervisor/updater.err.log"]).output)
    for name in replacements:
        assert cluster._container(name).exec_run(
            ["sh", "-c", NO_CLUSTER]).exit_code == 0

    print("Both old voters fenced and the conflicting placement view blocked recovery.", flush=True)
    client_view(mock_api, fresh_ips[0], None)
    # A previously fenced volume must not resume even if that node sees an old view.
    client_view(mock_api, former_ip, initial_ips)
    for name in former_names:
        cluster._container(name).restart(timeout=10)
    wait_until("former placement restarted PostgreSQL or etcd",
               lambda: members_fenced(former_names))
    # Exclude original nodes from the readiness count. They no longer own votes.
    cluster.wait_for_healthy(timeout=300)
    for name in [survivor_name, *replacements]:
        assert cluster.get_pg_system_id(name) == system_id

    # A PostgreSQL status snapshot can predate voter promotion.
    def all_voters(node, ips):
        try:
            members = cluster.etcd_cmd(node, "member", "list", retries=1).splitlines()
        except RuntimeError:
            return False
        return len(members) == 3 and all(line.endswith(", false") for line in members) and all(
            any(f"https://{ip}:2380" in line for line in members) for ip in ips)
    wait_until("recovery did not rebuild the three-member voting cluster",
               lambda: all_voters(survivor_name, current))
    assert cluster.exec_sql("SELECT value FROM placement_sentinel") == [("retained",)]
    print("Recovered three voters, the original PostgreSQL system ID, and the sentinel.", flush=True)

    # Lose the original survivor this time. The sole surviving replacement
    # inherited the old address history when it cloned PGDATA. It must also
    # have learned the previous cohort's fencing evidence while quorum held.
    second_survivor = replacements[0]
    second_ip = fresh_ips[0]

    def learned_previous_cutoffs():
        result = cluster._container(second_survivor).exec_run(["cat", COHORT])
        return result.exit_code == 0 and set(initial_ips).issubset(json.loads(result.output)["covered"])

    wait_until("replacement did not inherit historical fencing evidence",
               learned_previous_cutoffs)
    second_replacements = ["test-node6", "test-node7"]
    second_view = [second_ip, *(EXTRA_NODES[name].ip for name in second_replacements)]
    mock_api.set_nodes(second_view)
    second_former = [survivor_name, replacements[1]]
    wait_until("second set of former members did not fence",
               lambda: members_fenced(second_former))
    for name in second_replacements:
        cluster.spawn_fresh_node(name, base_env_from=second_survivor,
                                 unset_env=("EXPECTED_POSTGRES_SYSTEM_ID",))
    cluster.wait_for_healthy(timeout=300)
    wait_until("second recovery did not rebuild the three-member voting cluster",
               lambda: all_voters(second_survivor, second_view))
    for name in [second_survivor, *second_replacements]:
        assert cluster.get_pg_system_id(name) == system_id
    assert cluster.exec_sql("SELECT value FROM placement_sentinel") == [("retained",)]
    print("A replacement survived a second majority loss and recovered the original database.", flush=True)
