"""The port settings, as FluxOS maps them: every host port differs from the container's, and every container port from its default.

A member reaches another only through the other's host ports, and never itself
through its own public address: a redirect in each member's network namespace
stands in for the router, and what the member sends to its own address does not
pass it, as on a router without hairpin NAT.
"""
from __future__ import annotations

import json
import subprocess
import time

import psycopg2
import pytest

from tests.helpers.cluster import BASE_NODES
from tests.helpers.lifecycle import start_new_cluster

# container port, host port
PORTS = [(6432, 15432), (6433, 15439), (7008, 18008), (4379, 12379), (4380, 12380)]
ENV = {
    "HOST_POSTGRES_PORT": "15432", "HOST_PROXY_PORT": "15439", "HOST_PATRONI_API_PORT": "18008",
    "HOST_ETCD_CLIENT_PORT": "12379", "HOST_ETCD_PEER_PORT": "12380",
    "POSTGRES_PORT": "6432", "PROXY_LISTEN_PORT": "6433", "PATRONI_API_PORT": "7008",
    "ETCD_CLIENT_PORT": "4379", "ETCD_PEER_PORT": "4380",
}


@pytest.fixture(scope="module")
def running_cluster(project_dir, compose_cmd, built_image, faults):
    previous = compose_cmd[:]
    override = project_dir / ".pytest_cache" / "host-ports.json"
    override.parent.mkdir(exist_ok=True)
    override.write_text(json.dumps({"services": {name: {"environment": ENV} for name in BASE_NODES}}))
    compose_cmd[:] = previous + ["-f", str(override)]
    try:
        subprocess.run(compose_cmd + ["down", "-v", "--remove-orphans"], cwd=project_dir, check=True)
        start_new_cluster(project_dir, compose_cmd)
        # Only what arrives from outside is redirected: nat PREROUTING does not see a member's own packets.
        rules = "; ".join(f"iptables -t nat -A PREROUTING -p tcp --dport {host} -j REDIRECT --to-ports {inner}"
                          for inner, host in PORTS)
        # A member must not be reachable at a container port the router does not map.
        rules += "; " + "; ".join(f"iptables -t mangle -A PREROUTING ! -i lo -p tcp --dport {inner} -j DROP" for inner, _ in PORTS)
        for cfg in BASE_NODES.values():
            faults._in_netns(cfg.container_name, rules)
        yield
    finally:
        subprocess.run(compose_cmd + ["down", "-v", "--remove-orphans"], cwd=project_dir, check=False)
        compose_cmd[:] = previous


@pytest.fixture(scope="module")
def members(running_cluster, docker_client):
    """Members by name; the harness's own manager asks at the default ports."""
    return {name: docker_client.containers.get(cfg.container_name) for name, cfg in BASE_NODES.items()}


def _write(host: str, port: int, password: str, value: int) -> None:
    with psycopg2.connect(host=host, port=port, dbname="postgres", user="postgres", password=password, sslmode="require",
                          connect_timeout=5) as conn, conn.cursor() as cur:
        cur.execute("CREATE TABLE IF NOT EXISTS ports_probe (v int)")
        cur.execute("INSERT INTO ports_probe VALUES (%s)", (value,))


def _listed(container) -> list[dict]:
    out = container.exec_run(["curl", "-sk", "-m", "5", "https://127.0.0.1:7008/cluster"]).output
    try:
        return json.loads(out).get("members", [])
    except ValueError:
        return []


def _wait(what, check, timeout):
    deadline = time.time() + timeout
    while not (found := check()):
        assert time.time() < deadline, what
        time.sleep(3)
    return found


@pytest.mark.timeout(1800)
def test_a_cluster_forms_serves_and_fails_over_through_its_host_ports(members, pg_password):
    names = list(members)

    def streaming(container, count):
        listed = _listed(container)
        return listed if sum(m["state"] in ("running", "streaming") for m in listed) == count else None

    listed = _wait("the three members never ran", lambda: streaming(members[names[0]], 3), 600)
    assert {m["port"] for m in listed} == {15432}, listed
    assert all(":18008/" in m["api_url"] for m in listed), listed
    for name in names:  # every member's proxy, at its host port
        _wait(f"the proxy on {name} never routed", lambda n=name: _tries(lambda: _write(BASE_NODES[n].ip, 15439, pg_password, 1)), 90)
    # Its own etcd over loopback at the container port, the others' at their host ports.
    for name in names:
        hosts = members[name].exec_run(["grep", "-m1", "hosts:", "/etc/patroni/patroni.yml"]).output.decode()
        assert "127.0.0.1:4379" in hosts and all(f"{BASE_NODES[o].ip}:12379" in hosts for o in names if o != name), hosts
        assert f"{BASE_NODES[name].ip}:" not in hosts, f"{name} would ask itself at its public address: {hosts}"

    leader = next(m["name"] for m in listed if m["role"] == "leader")
    primary = next(n for n, cfg in BASE_NODES.items() if "node-" + cfg.ip.replace(".", "-") == leader)
    rest = [n for n in names if n != primary]
    members[primary].kill()
    _wait("no member took over", lambda: next((m for m in _listed(members[rest[0]]) if m["role"] == "leader" and m["name"] != leader
                                               and m["state"] == "running"), None), 180)
    _wait("no write through a surviving member's proxy", lambda: _tries(lambda: _write(BASE_NODES[rest[0]].ip, 15439, pg_password, 2)), 90)


def _tries(action) -> bool:
    try:
        action()
        return True
    except psycopg2.Error:
        return False
