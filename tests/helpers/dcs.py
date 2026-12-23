"""Patroni's keys in the cluster's etcd."""
from __future__ import annotations

import json


def patroni_scope(cluster) -> str:
    """The cluster's Patroni scope, as its first member was given it."""
    env = cluster._container("postgres-node1").attrs["Config"]["Env"]
    for item in env:
        if item.startswith("PATRONI_SCOPE="):
            return item.split("=", 1)[1]
    out = cluster._container("postgres-node1").exec_run(["sh", "-c", ". /etc/cluster_env; echo $PATRONI_SCOPE"])
    return out.output.decode().strip()


def set_dcs(cluster, node: str, **values) -> None:
    """Merge ``values`` into Patroni's configuration in etcd, through ``node``; ``parameters`` are PostgreSQL's."""
    key = f"/patroni/{patroni_scope(cluster)}/config"
    config = json.loads(cluster.etcd_cmd(node, "get", "--print-value-only", key))
    config.update({k: v for k, v in values.items() if k != "parameters"})
    config.setdefault("postgresql", {}).setdefault("parameters", {}).update(values.get("parameters", {}))
    cluster.etcd_cmd(node, "put", key, json.dumps(config))
