"""Who may log in to PostgreSQL, through its port and through a member's proxy.

A new cluster takes its members, by the certificate they show, and the app's
clients: beside a member, or through its proxy from another member's node, over
TLS that the proxy adds when the client has none. An outsider with the right
password is refused at both ports, and so is another app on a member's node,
which comes from that member's address or, on its own node, from the network's
gateway. CLIENT_ACCESS=any takes the outsider and says so; CLIENT_ACCESS=members
and CLIENT_ADDRESSES change a running cluster.

Every member is given a network of its own (its address alone), so that another
member's address is not on PostgreSQL's ``samenet``, as on separate nodes. The
test's own client comes from the host, the network's gateway, and is listed.
"""
from __future__ import annotations

import json
import subprocess
import time

import psycopg2
import pytest

from tests.helpers.access import ANYBODY, LOGIN_BY_CERTIFICATE, REPLICATION_BY_CERTIFICATE, wait_for_rules
from tests.helpers.cluster import BASE_NODES, ip
from tests.helpers.dcs import patroni_scope
from tests.helpers.lifecycle import cluster_with
from tests.helpers.measure import PG_PORT, member_name, node_for_member

OUTSIDER = "203.0.113.5"
PROXY_PORT = 5433
HOST = f"{ip(1)}/32"


@pytest.fixture(scope="module")
def running_cluster(project_dir, compose_cmd, built_image):
    spec = {n: {"environment": {"CLIENT_ADDRESSES": HOST}} for n in BASE_NODES}
    with cluster_with(project_dir, compose_cmd, "client-access", spec) as override:
        yield override


@pytest.fixture(scope="module")
def outsider(cluster, faults, docker_client):
    """A container on the network whose connections come from an address no member knows."""
    member = cluster._container("postgres-node1")
    network = next(iter(member.attrs["NetworkSettings"]["Networks"]))
    container = docker_client.containers.run(member.image.id, entrypoint=["sleep", "infinity"], network=network,
                                             name=f"{member.name}-outsider", detach=True)
    try:
        faults._in_netns(container.name, f"ip addr add {OUTSIDER}/32 dev eth0\n"
                                         f"ip route add {ip(0)}/24 dev eth0 src {OUTSIDER} metric 0")
        yield container
    finally:
        container.remove(force=True)


def _set_apart(cluster, faults) -> None:
    """Give each member its address alone, and the way to the others and the outsider."""
    for name, node in BASE_NODES.items():
        faults._in_netns(cluster._container(name).name,
                         "ip -4 addr show dev eth0 | grep -q '/32' && exit 0\n"
                         f"ip addr flush dev eth0\nip addr add {node.ip}/32 dev eth0\n"
                         f"ip route add {ip(0)}/24 dev eth0 src {node.ip}\nip route add {OUTSIDER}/32 dev eth0 src {node.ip}\n"
                         f"ip route add default via {ip(1)} dev eth0 src {node.ip}")


CERTIFICATE = "sslcert=/etc/ssl/cluster/postgres/client.crt sslkey=/etc/ssl/cluster/postgres/client.key"


def _login(container, host: str, port: int, password: str, sslmode: str, query: str = "SELECT 1", more: str = "") -> tuple[bool, str]:
    out = container.exec_run(["psql", "-X", "-At", "-c", query,
                              f"host={host} port={port} user=postgres dbname=postgres connect_timeout=10 sslmode={sslmode} {more}"],
                             environment={"PGPASSWORD": password, "HOME": "/tmp"}, user="postgres")
    return out.exit_code == 0, out.output.decode(errors="replace").strip()


def _wait_for_rules(cluster, what: str, done) -> None:
    wait_for_rules(cluster, what, done)
    time.sleep(12)  # Patroni's next cycle writes them, PostgreSQL reloads; the proxies read the members again


def _strict(rules: list[str]) -> bool:
    return LOGIN_BY_CERTIFICATE in rules and REPLICATION_BY_CERTIFICATE in rules and \
        f"host all all {HOST} reject # flux-agent" in rules and \
        not any(f" {n.ip}/32 " in rule for rule in rules for n in BASE_NODES.values())


ENCRYPTED = "SELECT ssl, client_dn IS NOT NULL FROM pg_stat_ssl WHERE pid = pg_backend_pid()"


@pytest.mark.timeout(1800)
def test_a_new_cluster_takes_its_members_and_the_app_only(cluster, faults, outsider, pg_password):
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    _wait_for_rules(cluster, "a new cluster is strict", _strict)
    _set_apart(cluster, faults)
    primary = node_for_member(cluster.get_leader())
    others = [n for n in BASE_NODES if n != primary]
    address = BASE_NODES[primary].ip

    out = cluster._container(primary).exec_run(
        ["psql", "-X", "-At", "-h", "/var/run/postgresql", "-c",
         "SELECT count(*) FROM pg_stat_replication r JOIN pg_stat_ssl s USING (pid) WHERE s.client_dn LIKE '%postgres-client%'"],
        user="postgres").output.decode().strip()
    assert out == "2", f"replicas that show a certificate: {out}"

    ok, said = _login(outsider, address, PG_PORT, pg_password, "require")
    assert not ok and "certificate" in said, f"an outsider over TLS: {said}"
    ok, said = _login(outsider, address, PG_PORT, pg_password, "disable")
    assert not ok and "no pg_hba.conf entry" in said, f"an outsider without TLS: {said}"
    for name in BASE_NODES:
        for sslmode in ("disable", "prefer"):
            ok, said = _login(outsider, BASE_NODES[name].ip, PROXY_PORT, pg_password, sslmode)
            assert not ok and "may not log in" in said, f"an outsider through {name}'s proxy, sslmode={sslmode}: {said}"

    for name in others:
        member = cluster._container(name)
        ok, said = _login(member, address, PG_PORT, pg_password, "require")
        assert not ok and "certificate" in said, f"another app on {name}'s node, over TLS: {said}"
        ok, said = _login(member, address, PG_PORT, pg_password, "disable")
        assert not ok and "no pg_hba.conf entry" in said, f"another app on {name}'s node, without TLS: {said}"
        for sslmode in ("disable", "prefer"):
            ok, said = _login(member, address, PROXY_PORT, pg_password, sslmode)
            assert not ok and "may not log in" in said, f"another app on {name}'s node, at the primary's proxy, sslmode={sslmode}: {said}"
        assert _login(member, address, PG_PORT, pg_password, "require", more=CERTIFICATE)[0], f"with the cluster's certificate from {name}'s node"
        assert _login(member, "127.0.0.1", PROXY_PORT, pg_password, "disable", ENCRYPTED) == (True, "t|t"), \
            f"what a client without TLS sends through {name}'s proxy is encrypted by the proxy"
        assert _login(member, "127.0.0.1", PROXY_PORT, pg_password, "require", ENCRYPTED) == (True, "t|f"), \
            f"a client's own TLS through {name}'s proxy"
        assert _login(member, "127.0.0.1", PROXY_PORT, pg_password, "require", ENCRYPTED, f"channel_binding=require {CERTIFICATE}") == \
            (True, "t|t"), f"channel binding and a certificate of the client's own through {name}'s proxy"
        assert _login(member, "127.0.0.1", PROXY_PORT, pg_password, "require", "SELECT host(inet_client_addr())") == (True, "127.0.0.1"), \
            f"a client's own TLS through {name}'s proxy comes in a tunnel"
    assert _login(cluster._container(primary), "127.0.0.1", PROXY_PORT, pg_password, "disable")[0], "the app beside the primary"


@pytest.mark.timeout(3600)
def test_the_setting_opens_and_closes_a_running_cluster(cluster, faults, outsider, project_dir, compose_cmd, running_cluster,
                                                        pg_password):
    def give(**environment: str) -> None:
        document = json.loads(running_cluster.read_text())
        for name in BASE_NODES:
            document["services"][name]["environment"] = environment
        running_cluster.write_text(json.dumps(document))
        primary = node_for_member(cluster.get_leader())
        for name in [n for n in BASE_NODES if n != primary] + [primary]:
            subprocess.run(compose_cmd + ["up", "-d", "--no-deps", "--no-build", "--force-recreate", name],
                           cwd=project_dir, check=True, capture_output=True)
            cluster.wait_for_healthy(expected_members=3, timeout=600)

    def outsider_gets_in(sslmode: str) -> dict[str, bool]:
        primary = node_for_member(cluster.get_leader())
        ways = {"PostgreSQL": (BASE_NODES[primary].ip, PG_PORT)}
        ways |= {f"{name}'s proxy": (node.ip, PROXY_PORT) for name, node in BASE_NODES.items()}
        return {way: _login(outsider, host, port, pg_password, sslmode)[0] for way, (host, port) in ways.items()}

    give(CLIENT_ACCESS="any")
    _wait_for_rules(cluster, "CLIENT_ACCESS=any", lambda rules: ANYBODY in rules)
    _set_apart(cluster, faults)
    assert all(outsider_gets_in("disable").values()), outsider_gets_in("disable")
    primary = node_for_member(cluster.get_leader())
    _login(outsider, BASE_NODES[primary].ip, PG_PORT, pg_password, "require", "SELECT pg_sleep(5)")
    read_logs = ["sh", "-c", "cat /var/log/supervisor/updater.*.log /var/log/supervisor/proxy.*.log"]
    logs = {n: cluster._container(n).exec_run(read_logs).output.decode(errors="replace") for n in BASE_NODES}
    assert f"role postgres from {OUTSIDER} over TLS" in logs[primary], "the primary did not name the outsider"
    for name in BASE_NODES:
        assert f"a client of the proxy from {OUTSIDER} without TLS" in logs[name], f"{name}'s proxy did not name the outsider"
    kept = f"/flux-pg/{patroni_scope(cluster)}/outside_logins/"
    keys = [kept + member_name(BASE_NODES[primary].ip)] + [kept + member_name(node.ip) + "/proxy" for node in BASE_NODES.values()]
    deadline = time.time() + 30
    while missing := [k for k in keys if OUTSIDER not in cluster.etcd_cmd(primary, "get", "--print-value-only", k)]:
        assert time.time() < deadline, f"etcd does not name the outsider under {missing}"
        time.sleep(2)

    # Each member's watch is one psql at a time, started again at its limit: the members and the setting are read anew.
    # The watch's psql is the one given "-q -At"; the sessions the WAL peers keep are given "-A -t -q".
    watches = "ps -eo pid=,comm=,args= | awk '$2 == \"psql\" && / -q -At / {print $1}'"
    first: dict[str, str] = {}
    again: set[str] = set()
    deadline = time.time() + 180
    while len(again) < len(BASE_NODES):
        for name in BASE_NODES:
            pids = cluster._container(name).exec_run(["sh", "-c", watches]).output.decode().split()
            assert len(pids) <= 1, f"{name} runs {len(pids)} watches at once"
            if pids and first.setdefault(name, pids[0]) != pids[0]:
                again.add(name)
        assert time.time() < deadline, f"the watch was not started again in 3 minutes on {sorted(set(BASE_NODES) - again)}"
        time.sleep(2)

    give(CLIENT_ACCESS="members", CLIENT_ADDRESSES=HOST)
    _wait_for_rules(cluster, "CLIENT_ACCESS=members", _strict)
    _set_apart(cluster, faults)
    assert not any(outsider_gets_in("prefer").values()), outsider_gets_in("prefer")

    give(CLIENT_ADDRESSES=f"{HOST},{OUTSIDER}")
    _wait_for_rules(cluster, "CLIENT_ADDRESSES", lambda rules: _strict(rules) and any(f" {OUTSIDER}/32 " in r for r in rules))
    _set_apart(cluster, faults)
    assert all(outsider_gets_in("require").values()), outsider_gets_in("require")
    assert not any(outsider_gets_in("disable").values()), "a listed address without TLS"


@pytest.mark.timeout(2400)
def test_another_app_on_a_members_node_is_no_component_of_this_one(cluster, docker_client, project_dir, compose_cmd, running_cluster, pg_password):
    """On its own node another app comes from the network's gateway, as this test's connections do: the owner lists it
    no more. A component of the app is on the container's network."""
    document = json.loads(running_cluster.read_text())
    for name in BASE_NODES:
        document["services"][name]["environment"] = {"CLIENT_ADDRESSES": "", "CLIENT_ACCESS": "members"}
    running_cluster.write_text(json.dumps(document))
    primary = node_for_member(cluster.get_leader())
    for name in [n for n in BASE_NODES if n != primary] + [primary]:
        subprocess.run(compose_cmd + ["up", "-d", "--no-deps", "--no-build", "--force-recreate", name], cwd=project_dir, check=True, capture_output=True)
        cluster.wait_for_healthy(expected_members=3, timeout=600)
    _wait_for_rules(cluster, "nobody is listed", lambda rules: _strict(rules) and not any(rule.startswith(f"hostssl all all {HOST} md5 #") for rule in rules))

    member = cluster._container("postgres-node1")
    component = docker_client.containers.run(member.image.id, entrypoint=["sleep", "infinity"], detach=True, name=f"{member.name}-component",
                                             network=next(iter(member.attrs["NetworkSettings"]["Networks"])))
    try:
        for name, node in BASE_NODES.items():
            for port, refusals in ((PG_PORT, ("certificate", "pg_hba.conf rejects")), (PROXY_PORT, ("may not log in",))):
                for sslmode in ("require", "disable"):
                    if port == PROXY_PORT and sslmode == "require":
                        continue  # the proxy declines TLS and says why to a client that goes on without
                    with pytest.raises(psycopg2.OperationalError) as refused:
                        psycopg2.connect(host=node.ip, port=port, user="postgres", password=pg_password, dbname="postgres", sslmode=sslmode, connect_timeout=10)
                    assert any(r in str(refused.value) for r in refusals), f"{name}:{port} sslmode={sslmode}: {refused.value}"
                assert _login(component, node.ip, port, pg_password, "disable")[0], f"the app's component at {name}:{port}"
    finally:
        component.remove(force=True)
