"""Members lost for good and replaced: what a cluster of three and of five does, and how long it takes.

A lost member's container and volumes are gone; the Flux API lists a new
placement in its stead, an empty member at a new address, as FluxOS places one.
While a majority lives, writes go on and the replacements join by themselves.
Once it is lost the data left on the survivors must come back under the same
identity: by the operator, who names the lost addresses in FENCED_FORMER_MEMBER_ADDRESSES,
or by the agents where the spec sets REPLACE_LOST_MAJORITY=true (run with
``--etcd-env REPLACE_LOST_MAJORITY=true``).

An acknowledged write is on two members. The members lost here are never both
holders of the newest one: the primary survives, so nothing may be lost.

Run with --timers production. The recovery time is from the replacements' start
to the first write, and to every member running.
"""
from __future__ import annotations

import time

import pytest

from tests.helpers.cluster import BASE_NODES, EXTRA_NODES
from tests.helpers.dcs import patroni_scope
from tests.helpers.measure import MeasuredRun, member_name, node_for_member

ALL = {**BASE_NODES, **EXTRA_NODES}
RECOVERY_SECONDS = 900


@pytest.fixture
def fresh(cluster, project_dir, compose_cmd, mock_api):
    """The base members of a new cluster, for each case: one leaves nothing a next case could start from."""
    from tests.helpers.lifecycle import start_new_cluster
    import subprocess
    subprocess.run(compose_cmd + ["down", "-v", "--remove-orphans"], cwd=project_dir, check=False)
    for name in EXTRA_NODES:
        cluster.remove_fresh_node(name)
    time.sleep(5)
    start_new_cluster(project_dir, compose_cmd)
    deadline = time.time() + 60
    while not mock_api.health():
        assert time.time() < deadline, "the mock Flux API did not start"
        time.sleep(1)
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    yield cluster
    for name in EXTRA_NODES:
        cluster.remove_fresh_node(name)


def _placement_recovery(cluster) -> bool:
    out = cluster._container("postgres-node1").exec_run(["printenv", "REPLACE_LOST_MAJORITY"]).output.decode().strip()
    return out == "true"


def _enrolled(cluster, names) -> bool:
    return all(cluster._container(n).exec_run(["test", "-s", "/var/lib/etcd/.flux-placement-cohort.json"]).exit_code == 0
               for n in names)


@pytest.mark.timeout(3600)
@pytest.mark.parametrize("size,lost", [(3, 1), (3, 2), (5, 2), (5, 3)], ids=lambda v: str(v))
def test_replacements_bring_the_cluster_back(fresh, faults, mock_api, pg_password, size, lost):
    cluster = fresh
    extra = list(EXTRA_NODES)
    grown, extra = extra[: size - 3], extra[size - 3:]
    members = [*BASE_NODES, *grown]
    if grown:
        mock_api.set_instances(size)
        mock_api.set_nodes([ALL[n].ip for n in members])
        for name in grown:
            cluster.spawn_fresh_node(name)
        cluster.wait_for_healthy(expected_members=size, timeout=900)
    system_id = cluster.get_pg_system_id("postgres-node1")
    primary = node_for_member(cluster.get_leader())
    automatic = _placement_recovery(cluster)
    if automatic:
        deadline = time.time() + 300
        while not _enrolled(cluster, members):
            assert time.time() < deadline, "the members never recorded the voting membership: the case proves nothing"
            time.sleep(5)
    # The base replicas first, so that the writers keep the primary's address.
    victims = ([n for n in BASE_NODES if n != primary] + grown)[:lost]
    survivors = [n for n in members if n not in victims]
    replacements = extra[:lost]
    majority_lost = 2 * len(survivors) <= size

    how = "automatic" if automatic else "operator"
    with MeasuredRun(cluster, pg_password, f"lost-for-good-{lost}-of-{size}-{how}", first=BASE_NODES[primary].ip) as run:
        run.extra.update(members=size, lost=lost, how=how if majority_lost else "none needed")
        run.settle(20)
        t_lost = run.timeline.mark("lost", members=[member_name(ALL[n].ip) for n in victims])
        for name in victims:
            cluster._container(name).remove(force=True, v=True)
            cluster.dynamic_nodes.discard(name)
        # FluxOS places anew once the lost holders' announcements have expired; shortened here.
        run.settle(60)
        mock_api.set_nodes([ALL[n].ip for n in survivors + replacements])
        t_new = run.timeline.mark("replacements start", members=[member_name(ALL[n].ip) for n in replacements])
        for name in replacements:
            cluster.spawn_fresh_node(name, base_env_from=primary)
        if majority_lost and not automatic:
            _retire(cluster, survivors + replacements, [ALL[n].ip for n in victims])
            run.timeline.mark("operator retired the lost members")
        t_writes = run.wait_for_writes_after(t_new, timeout=RECOVERY_SECONDS)
        deadline = t_new + RECOVERY_SECONDS
        while not _all_running(cluster, survivors + replacements):
            assert time.time() < deadline, f"not every member runs {RECOVERY_SECONDS} s after the replacements started"
            time.sleep(3)
        run.extra["first_write_after_replacements_s"] = round(t_writes - t_new, 1)
        run.extra["every_member_running_after_s"] = round(time.time() - t_new, 1)
        run.settle(10)
    print(f"[{lost} of {size} lost, {run.extra['how']}] outage {run.results['direct'].rto_seconds} s, writes "
          f"{run.extra['first_write_after_replacements_s']} s and every member "
          f"{run.extra['every_member_running_after_s']} s after the replacements started")

    for name in survivors + replacements:
        assert cluster.wait_for_pg_system_id(name) == system_id, f"{name} runs another database"
    for result in run.results.values():
        assert not result.lost, f"{result.writer} lost acknowledged writes {result.lost[:20]}"
        if not majority_lost:
            assert result.rto_seconds < 5, f"{result.writer} could not write for {result.rto_seconds} s with a majority alive"


def _retire(cluster, running: list[str], ips: list[str]) -> None:
    known = cluster._all_node_names
    cluster._all_node_names = lambda: running
    try:
        cluster.retire_fenced_nodes(ips)
    finally:
        cluster._all_node_names = known


def _all_running(cluster, names) -> bool:
    states = [(cluster.patroni_status(n) or {}) for n in names]
    return all(s.get("state") in ("running", "streaming") for s in states) and \
        sum(s.get("role") in ("primary", "master") for s in states) == 1


@pytest.mark.timeout(3600)
def test_five_members_losing_the_primary_and_a_replica_at_once_keep_writing(fresh, faults, mock_api, pg_password):
    """Three of five live, a majority: one of them must take over, and no acknowledged write may be lost."""
    cluster = fresh
    grown = list(EXTRA_NODES)[:2]
    mock_api.set_instances(5)
    mock_api.set_nodes([cfg.ip for cfg in BASE_NODES.values()] + [EXTRA_NODES[n].ip for n in grown])
    for name in grown:
        cluster.spawn_fresh_node(name)
    cluster.wait_for_healthy(expected_members=5, timeout=900)
    primary = node_for_member(cluster.get_leader())
    replica = next(n for n in BASE_NODES if n != primary)
    deadline = time.time() + 120
    while len(cluster.synchronous_standbys()) != 4:
        assert time.time() < deadline, f"/sync never named the four replicas: {cluster.synchronous_standbys()}"
        time.sleep(3)
    with MeasuredRun(cluster, pg_password, "primary-and-replica-of-five",
                     also=tuple(EXTRA_NODES[n].ip for n in grown)) as run:
        run.extra["sync"] = cluster.etcd_cmd(primary, "get", "--print-value-only", f"/patroni/{patroni_scope(cluster)}/sync")
        run.settle(20)
        t = run.timeline.mark("fault", action="docker kill", members=[primary, replica])
        for name in (primary, replica):
            faults.kill(BASE_NODES[name].container_name)
        try:
            run.settle(150)
            survivors = [n for n in [*BASE_NODES, *grown] if n not in (primary, replica)]
            leads = [n for n in survivors if (cluster.patroni_status(n) or {}).get("role") in ("primary", "master")]
            run.extra["primary_while_two_are_down"] = leads
        finally:
            for name in (primary, replica):
                faults.start(BASE_NODES[name].container_name)
        run.wait_for_writes_after(t, timeout=600)
        run.settle(10)
    for result in run.results.values():
        assert not result.lost, f"{result.writer} lost acknowledged writes {result.lost[:20]}"
    assert leads, f"no member took over within 150 s; /sync was {run.extra['sync']}"
