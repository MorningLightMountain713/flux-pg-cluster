"""The integration harness must not mistake cached membership for recovery."""

from contextlib import nullcontext

import pytest

from tests.helpers import cluster as helpers
from tests.helpers.timeline import Timeline


@pytest.fixture(autouse=True)
def reset_mock_api():
    # Unit tests require neither a mock API nor running Docker containers.
    yield


class Cursor:
    def __init__(self, writable):
        self.writable = writable

    def execute(self, query):
        assert "pg_is_in_recovery()" in query

    def fetchone(self):
        return (False, "off") if self.writable else (True, "on")


class Connection:
    def __init__(self, writable):
        self.writable = writable
        self.closed = False

    def cursor(self):
        return nullcontext(Cursor(self.writable))

    def close(self):
        self.closed = True


@pytest.mark.parametrize("writable,live_count,healthy", [(True, 3, True), (False, 3, False), (True, 1, False)])
def test_readiness_requires_writable_primary_and_direct_live_members(monkeypatch, writable, live_count, healthy):
    manager = helpers.ClusterManager(None)
    nodes = list(helpers.BASE_NODES)
    names = ["node-" + helpers.BASE_NODES[node].ip.replace(".", "-") for node in nodes]
    cached = {"members": [
        {"name": name, "role": "leader" if i == 0 else "replica", "state": "running"}
        for i, name in enumerate(names)
    ]}
    monkeypatch.setattr(manager, "cluster_status", lambda: cached)
    monkeypatch.setattr(manager, "patroni_status", lambda node: (
        {"state": "running", "patroni": {"name": names[nodes.index(node)]}}
        if nodes.index(node) < live_count else None
    ))
    opened = []
    monkeypatch.setattr(helpers.psycopg2, "connect", lambda **kwargs: opened.append(Connection(writable)) or opened[-1])
    # A cluster whose replication mode lets it fail over; that check reads etcd in the containers.
    monkeypatch.setattr(manager, "_failover_ready", lambda: True)
    now = [0]
    monkeypatch.setattr(helpers.time, "time", lambda: now[0])
    monkeypatch.setattr(helpers.time, "sleep", lambda delay: now.__setitem__(0, now[0] + delay))
    if healthy:
        assert manager.wait_for_healthy(timeout=1)
    else:
        with pytest.raises(TimeoutError):
            manager.wait_for_healthy(timeout=1)
    # A connection left open is a client beside the primary to the agent.
    assert opened and all(connection.closed for connection in opened)


@pytest.fixture
def clock(monkeypatch):
    now = [0]
    monkeypatch.setattr(helpers.time, "time", lambda: now[0])
    monkeypatch.setattr(helpers.time, "sleep", lambda delay: now.__setitem__(0, now[0] + delay))
    return now


def test_system_id_waits_for_a_member_whose_patroni_is_stopped(monkeypatch, clock):
    manager = helpers.ClusterManager(None)
    monkeypatch.setattr(manager, "patroni_status", lambda node: (
        {"database_system_identifier": "7"} if clock[0] >= 40 else None))
    assert manager.wait_for_pg_system_id("postgres-node2") == "7"


def test_system_id_fails_for_a_member_that_never_answers(monkeypatch, clock):
    manager = helpers.ClusterManager(None)
    monkeypatch.setattr(manager, "patroni_status", lambda node: None)
    with pytest.raises(TimeoutError, match="postgres-node2"):
        manager.wait_for_pg_system_id("postgres-node2", timeout=30)


@pytest.mark.parametrize("status,primary", [
    ({"state": "running", "role": "primary"}, True),
    ({"state": "running", "role": "master"}, True),
    ({"state": "running", "role": "replica"}, False),
    ({"state": "crashed", "role": "primary"}, False),
    ({"state": "stopped", "role": "primary"}, False),
    (None, False),
])
def test_a_member_whose_postgresql_is_dead_is_no_primary(monkeypatch, status, primary):
    manager = helpers.ClusterManager(None)
    monkeypatch.setattr(manager, "patroni_status", lambda node: status)
    assert manager.runs_as_primary("postgres-node1") is primary


def test_two_members_down_at_once_are_timed():
    timeline = Timeline({})
    timeline.events = [{"t": t, "kind": "member", "member": m, "answering": up} for t, m, up in
                       [(0, "a", True), (1, "b", True), (10, "a", False), (12, "b", False), (13, "b", True), (20, "b", False), (27, "a", True), (40, "b", True)]]
    assert timeline.longest_with_two_down() == 7
