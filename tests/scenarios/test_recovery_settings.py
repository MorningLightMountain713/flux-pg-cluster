"""The settings that decide whether a cluster may rebuild itself, and from whom: on, off, and what each prevents."""
from __future__ import annotations

import json
import re
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing

import psycopg2
import pytest
import requests

from tests.helpers.cluster import BASE_NODES, EXTRA_NODES, PROJECT
from tests.helpers.layout import DATA_DIR, NO_CLUSTER
from tests.helpers.lifecycle import start_new_cluster
from tests.helpers.measure import PROXY_PORT, member_name, node_for_member
from tests.helpers.waiting import wait_until
from tests.helpers.workload import dsn

NEW, NEW_TOO = "test-node4", "test-node5"
CONFIRMED = 200
COHORT = "/var/lib/etcd/.flux-placement-cohort.json"


@pytest.fixture
def deploy(cluster, project_dir, compose_cmd, mock_api):
    """deploy(env, per_node): a new cluster with these settings; deploy.redeploy(names, env) recreates members with more."""
    previous = compose_cmd[:]
    override = project_dir / ".pytest_cache" / "recovery-settings.json"
    override.parent.mkdir(exist_ok=True)
    spec = {"services": {name: {"environment": {}} for name in BASE_NODES}}

    def down():
        subprocess.run(compose_cmd + ["down", "-v", "--remove-orphans"], cwd=project_dir, check=False)

    class Deploy:
        def __call__(self, env: dict, per_node: dict | None = None):
            for name in BASE_NODES:
                spec["services"][name]["environment"] = env | (per_node or {}).get(name, {})
            override.write_text(json.dumps(spec))
            down()
            time.sleep(5)
            compose_cmd[:] = previous + ["-f", str(override)]
            start_new_cluster(project_dir, compose_cmd)
            deadline = time.time() + 60
            while not mock_api.health():
                assert time.time() < deadline, "the mock Flux API did not start"
                time.sleep(1)
            cluster.wait_for_healthy(expected_members=3, timeout=480)
            return cluster

        def redeploy(self, names, env: dict):
            for name in names:
                spec["services"][name]["environment"] = spec["services"][name]["environment"] | env
            override.write_text(json.dumps(spec))
            subprocess.run(compose_cmd + ["up", "-d", "--no-deps", "--no-build", "--force-recreate", *names], cwd=project_dir, check=True)

        def lose_etcd(self, survivors=tuple(BASE_NODES), env: dict | None = None):
            """Every host fails at once and etcd's state is gone; the survivors come back with PostgreSQL's data."""
            subprocess.run(compose_cmd + ["kill", *BASE_NODES], cwd=project_dir, check=True)
            subprocess.run(compose_cmd + ["rm", "-f", *BASE_NODES], cwd=project_dir, check=True)
            subprocess.run(["docker", "volume", "rm", *(f"{PROJECT}_etcd_data{i}" for i in (1, 2, 3))], check=True)
            self.redeploy(survivors, env or {})

    yield Deploy()
    for name in EXTRA_NODES:
        cluster.remove_fresh_node(name)
    # The cluster stays for the next test's setup, which resets the mock API, and for the module's own teardown.
    compose_cmd[:] = previous


def _leads(cluster) -> list[str]:
    return [n for n in BASE_NODES if (cluster.patroni_status(n) or {}).get("role") in ("primary", "master")]


def _write_sentinel(cluster) -> None:
    cluster.exec_sql("CREATE TABLE recovery_sentinel (v text)")
    cluster.exec_sql("INSERT INTO recovery_sentinel VALUES ('kept')")


def _assert_same_database(cluster, members, system_id: str) -> None:
    assert cluster.exec_sql("SELECT v FROM recovery_sentinel") == [("kept",)]
    assert {n: cluster.wait_for_pg_system_id(n) for n in members} == {n: system_id for n in members}


@pytest.mark.timeout(1800)
@pytest.mark.parametrize("allowed", ["true", "false"])
def test_dead_cluster_recovery_rebuilds_a_lost_etcd_or_leaves_it(deploy, allowed):
    cluster = deploy({"REBUILD_ETCD_AROUND_KEPT_DATA": allowed})
    system_id = cluster.get_pg_system_id("postgres-node1")
    _write_sentinel(cluster)
    deploy.lose_etcd()
    if allowed == "true":
        cluster.wait_for_healthy(expected_members=3, timeout=600)
        _assert_same_database(cluster, BASE_NODES, system_id)
        return
    until = time.time() + 300  # with recovery allowed it is back well within this
    while time.time() < until:
        assert not _leads(cluster), "a member leads although REBUILD_ETCD_AROUND_KEPT_DATA=false"
        time.sleep(10)
    for name in BASE_NODES:
        control = cluster._container(name).exec_run(["sh", "-c", f"d=$({DATA_DIR}); "
                                                     "/usr/lib/postgresql/$(cat $d/PG_VERSION)/bin/pg_controldata $d"]).output.decode()
        assert re.search(rf"system identifier: +{system_id}\b", control), f"{name} no longer holds the database: {control[:1500]}"


def _first_write(conninfo: str, until: float) -> float:
    """When a write first succeeds."""
    while time.time() < until:
        try:
            with closing(psycopg2.connect(conninfo)) as conn:
                conn.autocommit = True
                with conn.cursor() as cur:
                    cur.execute("INSERT INTO recovery_sentinel VALUES ('after')")
            return time.time()
        except psycopg2.Error:
            time.sleep(1)
    raise AssertionError(f"no write within the time: {conninfo.split(' password=')[0]}")


@pytest.mark.timeout(1800)
def test_the_proxies_serve_as_soon_as_the_rebuilt_cluster_leads(deploy, pg_password):
    """The proxies route by the present members, which the agent's cycle writes. A cycle is a minute where the
    suite's clusters run one every five seconds: the proxies must not stay closed for one after PostgreSQL leads."""
    cluster = deploy({"REBUILD_ETCD_AROUND_KEPT_DATA": "true", "RECONCILE_INTERVAL_SECONDS": "60"})
    _write_sentinel(cluster)
    # Every node loses power and comes back with etcd's directory empty: the containers are the same ones, started
    # again, and hold what they knew of the members.
    names = [cfg.container_name for cfg in BASE_NODES.values()]
    subprocess.run(["docker", "kill", *names], check=True)
    for i in (1, 2, 3):
        subprocess.run(["docker", "run", "--rm", "-v", f"{PROJECT}_etcd_data{i}:/e", "alpine:3", "sh", "-c",
                        "find /e -mindepth 1 -delete"], check=True)
    subprocess.run(["docker", "start", *names], check=True)
    ips = [cfg.ip for cfg in BASE_NODES.values()]
    until = time.time() + 900
    with ThreadPoolExecutor(2) as pool:
        direct = pool.submit(_first_write, dsn(ips, 5432, pg_password), until)
        proxied = pool.submit(_first_write, dsn(ips, 5433, pg_password), until)
        direct, proxied = direct.result(), proxied.result()
    print(f"after a rebuilt etcd: the first write through a proxy {proxied - direct:+.1f} s after the first direct one")
    assert proxied - direct < 20, f"the proxies served {proxied - direct:.0f} s after PostgreSQL took writes"


@pytest.mark.timeout(1800)
def test_a_failover_just_before_etcd_is_lost_does_not_block_the_recovery(deploy, faults):
    """Two disks say "primary": the one whose timeline is the newer holds the database."""
    cluster = deploy({})
    system_id = cluster.wait_for_pg_system_id("postgres-node1")
    first = node_for_member(cluster.get_leader())
    faults.kill(BASE_NODES[first].container_name)
    cluster.wait_for_leader_change(member_name(BASE_NODES[first].ip))
    _write_sentinel(cluster)
    deploy.lose_etcd()
    cluster.wait_for_healthy(expected_members=3, timeout=600)
    _assert_same_database(cluster, BASE_NODES, system_id)


@pytest.mark.timeout(1800)
def test_the_replica_that_holds_every_confirmed_write_is_chosen(deploy, faults, mock_api, pg_password):
    """The primary is lost for good with etcd, while one of the two replicas is behind."""
    cluster = deploy({})
    system_id = cluster.wait_for_pg_system_id("postgres-node1")
    primary = node_for_member(cluster.get_leader())
    # pg_control is to speak for the wrong one: which looks newer there depends on when each was cloned.
    holder, behind = sorted((n for n in BASE_NODES if n != primary), key=cluster.control_position)
    wait_until("not both replicas were named synchronous standbys", lambda: len(cluster.synchronous_standbys()) == 2)
    _write_sentinel(cluster)
    cluster.exec_sql("CREATE TABLE confirmed (v int)")
    faults.partition(BASE_NODES[behind].container_name, [BASE_NODES[primary].ip])
    writer = psycopg2.connect(host=BASE_NODES[primary].ip, port=5432, dbname="postgres", user="postgres",
                              password=pg_password, sslmode="require", connect_timeout=5)
    writer.autocommit = True
    for v in range(CONFIRMED):
        writer.cursor().execute("INSERT INTO confirmed VALUES (%s)", (v,))
    received = {n: cluster.patroni_status(n)["xlog"]["received_location"] for n in (behind, holder)}
    control = {n: cluster.control_position(n) for n in (behind, holder)}
    assert received[behind] < received[holder] and control[behind] > control[holder], \
        f"pg_control does not mislead, the case proves nothing: received {received}, pg_control {control}"

    deploy.lose_etcd([behind, holder], {"FENCED_FORMER_MEMBER_ADDRESSES": BASE_NODES[primary].ip})
    mock_api.set_nodes([BASE_NODES[behind].ip, BASE_NODES[holder].ip, EXTRA_NODES[NEW].ip])
    cluster.spawn_fresh_node(NEW, base_env_from=holder)
    cluster.wait_for_healthy(expected_members=3, timeout=900)
    assert cluster.exec_sql("SELECT count(*) FROM confirmed") == [(CONFIRMED,)]
    _assert_same_database(cluster, [behind, holder, NEW], system_id)


@pytest.mark.timeout(1800)
def test_members_without_the_sql_proxy_form_a_cluster_and_recover_it(deploy, pg_password):
    """PROXY_ENABLED=false on every member: clients are refused, the members still confirm each other."""
    cluster = deploy({"PROXY_ENABLED": "false"})
    system_id = cluster.wait_for_pg_system_id("postgres-node1")
    for cfg in BASE_NODES.values():
        with pytest.raises(psycopg2.OperationalError, match="PROXY_ENABLED=false"):
            psycopg2.connect(host=cfg.ip, port=PROXY_PORT, user="postgres", password=pg_password, dbname="postgres", connect_timeout=10)
    _write_sentinel(cluster)
    deploy.lose_etcd()
    cluster.wait_for_healthy(expected_members=3, timeout=600)
    _assert_same_database(cluster, BASE_NODES, system_id)


@pytest.mark.timeout(1800)
def test_seed_addresses_let_a_replacement_in_whose_flux_view_is_empty(deploy, mock_api):
    cluster = deploy({})
    system_id = cluster.get_pg_system_id("postgres-node1")
    leader = cluster.get_leader()
    victim = next(n for n in ("postgres-node3", "postgres-node2") if member_name(BASE_NODES[n].ip) != leader)
    stays = [n for n in BASE_NODES if n != victim]
    cluster.kill_node(victim)
    mock_api.set_nodes([BASE_NODES[n].ip for n in stays] + [EXTRA_NODES[NEW].ip])
    # The new member's own view of the app names only itself.
    requests.put(f"{mock_api.base_url}/admin/client-nodes/{EXTRA_NODES[NEW].ip}",
                 json={"nodes": [{"ip": EXTRA_NODES[NEW].ip}]}, timeout=10).raise_for_status()

    cluster.spawn_fresh_node(NEW, unset_env=("EXPECTED_POSTGRES_SYSTEM_ID",))
    time.sleep(120)
    alone = cluster._container(NEW).exec_run(["sh", "-ec", NO_CLUSTER])
    assert alone.exit_code == 0, "without seeds the member found the cluster: the case proves nothing about them"
    cluster.remove_fresh_node(NEW)

    cluster.spawn_fresh_node(NEW, unset_env=("EXPECTED_POSTGRES_SYSTEM_ID",),
                             env_overrides={"KNOWN_MEMBER_ADDRESSES": ",".join(BASE_NODES[n].ip for n in stays)})
    cluster.wait_for_healthy(expected_members=3, timeout=600)
    assert cluster.wait_for_pg_system_id(NEW) == system_id


@pytest.mark.timeout(1800)
def test_retired_addresses_in_the_spec_bring_a_cluster_back_from_one_member(deploy, mock_api):
    """FENCED_FORMER_MEMBER_ADDRESSES as an owner sets it: in the spec, which recreates the surviving member."""
    cluster = deploy({})
    system_id = cluster.get_pg_system_id("postgres-node1")
    _write_sentinel(cluster)
    leader = cluster.get_leader()
    survivor = next(n for n, cfg in BASE_NODES.items() if member_name(cfg.ip) == leader)
    lost = [n for n in BASE_NODES if n != survivor]
    for name in lost:
        cluster.kill_node(name)
    new = [EXTRA_NODES[n].ip for n in (NEW, NEW_TOO)]
    mock_api.set_nodes([BASE_NODES[survivor].ip, *new])
    for name in (NEW, NEW_TOO):
        cluster.spawn_fresh_node(name, base_env_from=survivor)
    time.sleep(120)
    assert not _leads(cluster), "the survivor took over before the lost members were retired"

    retired = {"FENCED_FORMER_MEMBER_ADDRESSES": ",".join(BASE_NODES[n].ip for n in lost)}
    deploy.redeploy([survivor], retired)
    for name in (NEW, NEW_TOO):
        cluster.spawn_fresh_node(name, base_env_from=survivor, env_overrides=retired)
    cluster.wait_for_healthy(expected_members=3, timeout=900)
    _assert_same_database(cluster, [survivor, NEW, NEW_TOO], system_id)


@pytest.fixture
def replaced_once(deploy, mock_api):
    """A cluster that replaced one lost replica, nobody having retired its address, and the members it has now."""
    cluster = deploy({})
    leader = cluster.get_leader()
    lost = next(n for n, cfg in BASE_NODES.items() if member_name(cfg.ip) != leader)
    kept = [n for n in BASE_NODES if n != lost]
    cluster.kill_node(lost)
    mock_api.set_nodes([BASE_NODES[n].ip for n in kept] + [EXTRA_NODES[NEW].ip])
    cluster.spawn_fresh_node(NEW, base_env_from=kept[0])
    cluster.wait_for_healthy(expected_members=3, timeout=600)
    members = [*kept, NEW]
    wait_until("not every member recorded the replaced one as former",
               lambda: all(cluster.former_members(n) == [BASE_NODES[lost].ip] for n in members), timeout=240)
    _write_sentinel(cluster)
    return cluster, kept


@pytest.mark.timeout(2400)
def test_a_member_replaced_earlier_does_not_block_the_recovery_of_a_lost_etcd(replaced_once):
    """REBUILD_ETCD_AROUND_KEPT_DATA, without an operator: the replaced member never answers again."""
    cluster, kept = replaced_once
    members = [*kept, NEW]
    system_id = cluster.wait_for_pg_system_id(kept[0])
    cluster.lose_etcd(members)
    cluster.wait_for_healthy(expected_members=3, timeout=600)
    _assert_same_database(cluster, members, system_id)


@pytest.mark.timeout(3000)
def test_a_member_replaced_before_the_placement_guard_does_not_block_it(replaced_once, deploy, mock_api):
    """REPLACE_LOST_MAJORITY comes into the spec after a replacement: the guard never covered that address."""
    cluster, kept = replaced_once
    system_id = cluster.wait_for_pg_system_id(kept[0])
    for name in kept:
        deploy.redeploy([name], {"REPLACE_LOST_MAJORITY": "true"})
        cluster.wait_for_healthy(expected_members=3, timeout=600)
    cluster.spawn_fresh_node(NEW, base_env_from=kept[0])
    cluster.wait_for_healthy(expected_members=3, timeout=600)
    wait_until("the members never recorded the voting membership: the case proves nothing", lambda: all(
        cluster._container(n).exec_run(["test", "-s", COHORT]).exit_code == 0 for n in [*kept, NEW]), timeout=300)

    leader = cluster.get_leader()
    survivor = next((n for n in kept if member_name(BASE_NODES[n].ip) == leader), kept[0])
    cluster.kill_node(next(n for n in kept if n != survivor))
    cluster.remove_fresh_node(NEW)
    replacements = ["test-node6", "test-node7"]
    mock_api.set_nodes([BASE_NODES[survivor].ip] + [EXTRA_NODES[n].ip for n in replacements])
    for name in replacements:
        cluster.spawn_fresh_node(name, base_env_from=survivor)
    cluster.wait_for_healthy(expected_members=3, timeout=900)
    _assert_same_database(cluster, [survivor, *replacements], system_id)
