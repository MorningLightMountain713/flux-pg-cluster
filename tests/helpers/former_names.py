"""The names settings had in earlier images, and a spec written in them.

Production's specs were written for those images, and the image they run today reads no other names: a cluster that
starts on that image is given its settings under the former names, as it is in production.
"""
from __future__ import annotations

import json
import subprocess
from pathlib import Path

# Today's name of a setting and the names it had, the first of which a spec in former names uses
# (internal/config/names.go has the same table; a unit test holds the two together).
FORMER_NAMES = {
    "CREATE_CLUSTER_WHEN_EMPTY": ["AUTO_BOOTSTRAP_IF_FRESH", "ALLOW_NEW_CLUSTER_BOOTSTRAP"],
    "ETCD_UNREACHABLE_CYCLES_BEFORE_RECOVERY": ["ETCD_UNAVAILABLE_RECOVERY_CYCLES"],
    "FENCED_FORMER_MEMBER_ADDRESSES": ["RETIRED_CLUSTER_IPS"],
    "KNOWN_MEMBER_ADDRESSES": ["CLUSTER_SEED_IPS"],
    "MEMBER_LIST_STABLE_CYCLES": ["DESIRED_STATE_STABILITY_CYCLES"],
    "PATRONI_MAXIMUM_LAG_ON_FAILOVER": ["PATRONI_MAX_LAG"],
    "PATRONI_PRIMARY_START_TIMEOUT": ["PATRONI_MASTER_START_TIMEOUT"],
    "PATRONI_PRIMARY_STOP_TIMEOUT": ["PATRONI_MASTER_STOP_TIMEOUT"],
    "PEER_CONFIRMATION_CYCLES": ["BOOTSTRAP_PEER_CONFIRM_CYCLES"],
    "PEER_PROBE_INTERVAL_SECONDS": ["BOOTSTRAP_PEER_PROBE_INTERVAL_SECONDS"],
    "PEER_PROBE_TIMEOUT_SECONDS": ["BOOTSTRAP_PEER_PROBE_TIMEOUT_SECONDS"],
    "PROXY_PRIMARY_LOOKUP_INTERVAL_SECONDS": ["PROXY_HEALTH_INTERVAL_SECONDS"],
    "REBUILD_ETCD_AROUND_KEPT_DATA": ["DEAD_CLUSTER_RECOVERY"],
    "RECONCILE_INTERVAL_SECONDS": ["UPDATE_INTERVAL_SECONDS"],
    "REPLACE_LOST_MAJORITY": ["FLUX_PLACEMENT_RECOVERY"],
    "TLS_CA_SECRET": ["SSL_PASSPHRASE"],
    "TLS_CERT_VALIDITY_DAYS": ["SSL_CERT_VALIDITY_DAYS"],
    "TLS_ENABLED": ["SSL_ENABLED"],
}
# What only this harness sets, which a member of either image needs under its own name for it.
HARNESS_NAMES = {"MEMBER_ADDRESS": "MY_IP", "ETCD_NEW_CLUSTER_HINT_INTERVAL_SECONDS": "FNF_COOLDOWN_SECS"}


def in_former_names(environment: dict[str, str]) -> dict[str, str]:
    """What to add to ``environment`` so that it reads as a spec written for an earlier image: each setting under its
    former name, and blank under today's, which a member then reads as unset."""
    added = {}
    for name, value in environment.items():
        if name in FORMER_NAMES and value not in (None, ""):
            added[FORMER_NAMES[name][0]] = value
            added[name] = ""
        elif name in HARNESS_NAMES and value not in (None, ""):
            added[HARNESS_NAMES[name]] = value
    return added


def former_names_overlay(project_dir: Path, compose_cmd: list[str], name: str = "former-names") -> Path:
    """A compose file, called ``name``, that turns the members' settings, as ``compose_cmd`` resolves them, into
    former names."""
    resolved = json.loads(subprocess.run(compose_cmd + ["config", "--format", "json"], cwd=project_dir, check=True,
                                         capture_output=True, text=True).stdout)
    services = {name: {"environment": in_former_names(service.get("environment") or {})}
                for name, service in resolved["services"].items() if name.startswith("postgres-node")}
    overlay = project_dir / ".pytest_cache" / f"{name}.json"
    overlay.parent.mkdir(exist_ok=True)
    overlay.write_text(json.dumps({"services": services}))
    return overlay
