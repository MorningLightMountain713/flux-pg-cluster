"""Patroni's REST API write endpoints answer only a holder of the cluster's certificate.

Every app on a Flux node leaves it from the node's address, so an address is
no credential. A caller inside a member's container, with that member's
address, posts to another member's ``/reload`` (a write endpoint that changes
nothing): without a certificate it must be refused once every member runs this
release, and with the member certificate accepted. Reads stay open.
"""
from __future__ import annotations

import time

import pytest
import requests
import urllib3

from tests.helpers.cluster import BASE_NODES

urllib3.disable_warnings()

CERT = "--cert /etc/ssl/cluster/patroni/server.crt --key /etc/ssl/cluster/patroni/server.key"


def _post_reload(cluster, caller: str, target: str, cert: str = "") -> str:
    url = f"https://{BASE_NODES[target].ip}:8008/reload"
    out = cluster._container(caller).exec_run(
        ["sh", "-c", f"curl -sk -m 10 -o /dev/null -w '%{{http_code}}' -X POST {cert} {url}"])
    return out.output.decode(errors="replace").strip()


@pytest.mark.timeout(1200)
def test_write_endpoints_require_the_cluster_certificate(cluster):
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    caller, target = list(BASE_NODES)[:2]

    # The members switch once each has seen every member advertise its certificate.
    deadline = time.time() + 600
    while (code := _post_reload(cluster, caller, target)) != "403":
        assert time.time() < deadline, (
            f"an unauthenticated caller with a member's address still reaches POST /reload (HTTP {code})")
        time.sleep(10)
    assert _post_reload(cluster, caller, target, CERT) in ("200", "202"), "the member certificate was refused"
    for name in BASE_NODES:
        r = requests.get(f"https://{BASE_NODES[name].ip}:8008/patroni", timeout=5, verify=False)
        assert r.status_code == 200, f"{name}: a read without a certificate was refused ({r.status_code})"
    # Members still act on each other: a switchover goes through the write endpoints.
    leader = cluster.get_leader()
    candidate = next(m for m in cluster.synchronous_standbys() if m != leader)
    out = cluster._container(next(n for n in BASE_NODES if BASE_NODES[n].ip == leader.replace("node-", "").replace("-", "."))).exec_run(
        ["patronictl", "-c", "/etc/patroni/patroni.yml", "switchover", "--leader", leader,
         "--candidate", candidate, "--force"], user="postgres")
    deadline = time.time() + 120
    while cluster.get_leader() != candidate:
        assert time.time() < deadline, f"switchover to {candidate} did not happen: {out.output.decode()[-500:]}"
        time.sleep(3)
    cluster.wait_for_healthy(expected_members=3, timeout=300)
