"""PostgreSQL's access rules, as the cluster's configuration has them."""
from __future__ import annotations

import json
import time

ANYBODY = "host all all 0.0.0.0/0 md5"
REPLICATION_BY_CERTIFICATE = "hostssl replication replicator 0.0.0.0/0 md5 clientcert=verify-ca"
LOGIN_BY_CERTIFICATE = "hostssl all all 0.0.0.0/0 md5 clientcert=verify-ca"


def login_rules(cluster) -> list[str]:
    out = cluster._container("postgres-node1").exec_run(["curl", "-sk", "-m", "5", "https://127.0.0.1:8008/config"]).output
    try:
        return json.loads(out)["postgresql"].get("pg_hba", [])
    except (ValueError, KeyError):
        return []


def wait_for_rules(cluster, what: str, done, timeout: int = 180) -> None:
    deadline = time.time() + timeout
    while not done(login_rules(cluster)):
        assert time.time() < deadline, f"{what}: the rules are still {login_rules(cluster)}"
        time.sleep(2)
