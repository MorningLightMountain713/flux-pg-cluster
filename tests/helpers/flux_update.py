"""An app's update as FluxOS makes it, 8.27 and 8.28, and the new container each member gets from one."""
from __future__ import annotations

import subprocess
import time
from typing import Callable, Iterable

from tests.helpers.cluster import BASE_NODES, PROJECT

EVERY_SECONDS = 30  # from one member's new container to the next one's, whatever state the first is in
TURN_SECONDS = 80  # FluxOS 8.28: from one member's new container to the next one's, the first being healthy again
SECOND_START_SECONDS = 11  # FluxOS starts each new container a second time


def new_container(project_dir, compose_cmd: list[str], name: str, *, stopped: bool = True, loses: Iterable[str] = ()) -> None:
    """A new container for this member with PostgreSQL's data kept. The old one is stopped first, as FluxOS does, or
    killed. Its certificates go with it, as they do where no mount holds them; so does each volume in ``loses``
    ("etcd")."""
    container = BASE_NODES[name].container_name
    if stopped:
        subprocess.run(["docker", "stop", "-t", "20", container], check=True, capture_output=True)
    subprocess.run(["docker", "rm", "-f", container], check=True, capture_output=True)
    for volume in ("ssl_certs", *(f"{kind}_data" for kind in loses)):
        subprocess.run(["docker", "volume", "rm", f"{PROJECT}_{volume}{name[-1]}"], check=True, capture_output=True)
    subprocess.run(compose_cmd + ["up", "-d", "--no-deps", "--no-build", name], cwd=project_dir, check=True, capture_output=True)


def flux_update(project_dir, compose_cmd: list[str], order: Iterable[str], *, loses: Iterable[str] = (),
                recreated: Callable[[str], None] = lambda name: None) -> None:
    """Give each member in ``order`` a new container, one every 30 seconds without a look at the others, each started a
    second time. ``recreated`` is told of each. Returns 30 seconds after the last one's."""
    for name in order:
        due = time.time() + EVERY_SECONDS
        new_container(project_dir, compose_cmd, name, loses=loses)
        recreated(name)
        time.sleep(SECOND_START_SECONDS)
        subprocess.run(["docker", "restart", "-t", "5", BASE_NODES[name].container_name], check=True, capture_output=True)
        time.sleep(max(0.0, due - time.time()))


def flux_update_in_turns(project_dir, compose_cmd: list[str], docker_client, order: Iterable[str], *,
                         turn: Callable[[str], None] = lambda name: None) -> None:
    """As FluxOS 8.28 gives an update to an app that asks for waitHealthy: one member after another, whoever is
    primary, each once the one before is healthy. ``turn`` is told of each before its container goes."""
    for name in order:
        turn(name)
        due = time.time() + TURN_SECONDS
        new_container(project_dir, compose_cmd, name)
        time.sleep(SECOND_START_SECONDS)
        container = BASE_NODES[name].container_name
        subprocess.run(["docker", "restart", "-t", "5", container], check=True, capture_output=True)
        deadline = time.time() + 600
        while docker_client.containers.get(container).attrs["State"]["Health"]["Status"] != "healthy":
            assert time.time() < deadline, f"{name} is not healthy 10 minutes after its new container"
            time.sleep(2)
        time.sleep(max(0.0, due - time.time()))
