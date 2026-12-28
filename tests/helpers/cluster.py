from __future__ import annotations

from contextlib import closing
import json
import os
import re
import time
from dataclasses import dataclass
from typing import Optional

import docker
import psycopg2
import requests
from docker.errors import NotFound

from tests.helpers.layout import DATA_DIR


@dataclass(frozen=True)
class NodeConfig:
    container_name: str
    ip: str
    patroni_port: int = 8008
    pg_port: int = 5432
    etcd_client_port: int = 2379


# The compose project; docker-compose.yml names its containers, images and
# network after it.
PROJECT = os.environ.get("PGC_PROJECT", "flux-pg-cluster")

# The cluster network's first two octets; concurrent runs on one host each take
# their own (docker-compose.yml subnet ${PGC_NET}.0.0/16).
NET = os.environ.get("PGC_NET", "172.20")


def ip(host: int) -> str:
    """An address on the cluster network."""
    return f"{NET}.0.{host}"


MOCK_API_URL = f"http://{ip(5)}:80"

APP_NAME = "myapp-postgres"  # the .env file's, and the mock Flux API's

# The image compose builds for the cluster under test.
NODE_IMAGE = f"{PROJECT}-postgres-node1:latest"

BASE_NODES = {
    "postgres-node1": NodeConfig(f"{PROJECT}-postgres-node1-1", ip(10)),
    "postgres-node2": NodeConfig(f"{PROJECT}-postgres-node2-1", ip(11)),
    "postgres-node3": NodeConfig(f"{PROJECT}-postgres-node3-1", ip(12)),
}

EXTRA_NODES = {
    "test-node4": NodeConfig(f"{PROJECT}-test-node4", ip(13)),
    "test-node5": NodeConfig(f"{PROJECT}-test-node5", ip(14)),
    "test-node6": NodeConfig(f"{PROJECT}-test-node6", ip(15)),
    "test-node7": NodeConfig(f"{PROJECT}-test-node7", ip(16)),
    "test-node8": NodeConfig(f"{PROJECT}-test-node8", ip(17)),
}

NETWORK_NAME = f"{PROJECT}_cluster_network"


def peer_ips(node: str) -> list[str]:
    """The addresses of the base members other than ``node``."""
    return [cfg.ip for name, cfg in BASE_NODES.items() if name != node]


# What an extra member started with keep_data keeps across containers: the paths a compose member has volumes for.
KEPT_VOLUMES = {"data": "/var/lib/postgresql/data", "etcd": "/var/lib/etcd", "certs": "/etc/ssl/cluster"}


HEALTHY_STATES = {"running", "streaming", "in archive recovery"}


class ClusterManager:
    def __init__(self, docker_client: docker.DockerClient) -> None:
        self.docker_client = docker_client
        self.dynamic_nodes: set[str] = set()

    def _config_for(self, node_name: str) -> NodeConfig:
        if node_name in BASE_NODES:
            return BASE_NODES[node_name]
        if node_name in EXTRA_NODES:
            return EXTRA_NODES[node_name]
        raise KeyError(f"Unknown node: {node_name}")

    def _all_node_names(self) -> list[str]:
        return list(BASE_NODES) + list(self.dynamic_nodes)

    def _container(self, node_name: str):
        return self.docker_client.containers.get(self._config_for(node_name).container_name)

    def patroni_status(self, node_name: str) -> Optional[dict]:
        cfg = self._config_for(node_name)
        try:
            response = requests.get(
                f"https://{cfg.ip}:{cfg.patroni_port}/patroni",
                timeout=5,
                verify=False,
            )
            response.raise_for_status()
        except requests.RequestException:
            return None
        return response.json()

    def runs_as_primary(self, node_name: str) -> bool:
        """Whether the member's PostgreSQL runs, as a primary. Patroni goes on naming the last role of a dead one."""
        status = self.patroni_status(node_name) or {}
        return status.get("state") == "running" and status.get("role") in ("primary", "master")

    def cluster_status(self) -> Optional[dict]:
        for node_name in self._all_node_names():
            cfg = self._config_for(node_name)
            try:
                response = requests.get(
                    f"https://{cfg.ip}:{cfg.patroni_port}/cluster",
                    timeout=5,
                    verify=False,
                )
                response.raise_for_status()
                return response.json()
            except requests.RequestException:
                continue
        return None

    def get_leader(self) -> Optional[str]:
        status = self.cluster_status()
        members = status.get("members", []) if status else []
        for member in members:
            if member.get("role") in {"leader", "master", "primary"}:
                return member.get("name")

        for node_name in self._all_node_names():
            member_status = self.patroni_status(node_name)
            if member_status and member_status.get("role") in {"master", "primary"}:
                return member_status.get("name")
        return None

    def _failover_ready(self) -> bool:
        """Under synchronous or quorum replication Patroni promotes only a member
        the /sync key names, so the cluster can fail over only once it names a
        synchronous or quorum standby."""
        # Any running member's etcd, replacements first: after a majority
        # replacement the base members are fenced and run no etcd.
        mode = None
        for node in [*self.dynamic_nodes, *BASE_NODES]:
            try:
                container = self._container(node)
                if container.status != "running":
                    continue
                scope = next((item.split("=", 1)[1] for item in container.attrs["Config"]["Env"]
                              if item.startswith("PATRONI_SCOPE=")), "postgres-cluster")
                raw = self.etcd_cmd(node, "get", "--print-value-only", f"/patroni/{scope}/config", retries=1)
                mode = json.loads(raw).get("synchronous_mode", False) if raw.strip() else False
                break
            except Exception:  # noqa: BLE001 - no etcd here, or busy: try the next member
                continue
        if mode is None:
            return False
        if mode in (False, "off", "false"):
            return True
        return bool(self.synchronous_standbys())

    def synchronous_standbys(self) -> list[str]:
        """Members a commit may wait for: Patroni's role is sync_standby under `on`, quorum_standby under quorum."""
        members = (self.cluster_status() or {}).get("members", [])
        return [m["name"] for m in members if m.get("role") in ("sync_standby", "quorum_standby")]

    def switch_to_quorum_commit(self, timeout: int = 120) -> None:
        """Set the running cluster to quorum commit through its own Patroni, as the migration does before a release,
        and return once the primary's commits wait for a quorum (``synchronous_standby_names`` begins with ANY)."""
        leader_ip = (self.get_leader() or "").replace("node-", "").replace("-", ".")
        node = next(name for name, cfg in BASE_NODES.items() if cfg.ip == leader_ip)
        out = self._container(node).exec_run(
            ["patronictl", "-c", "/etc/patroni/patroni.yml", "edit-config", "--force", "-s", "synchronous_mode=quorum"],
            user="postgres",
        )
        if out.exit_code != 0:
            raise RuntimeError(f"patronictl edit-config failed: {out.output.decode(errors='replace')}")
        deadline = time.time() + timeout
        while time.time() < deadline:
            rows = self.exec_sql("SHOW synchronous_standby_names")
            if rows and rows[0][0].startswith("ANY "):
                return
            time.sleep(1)
        raise TimeoutError(f"the primary does not wait for a quorum within {timeout}s")

    def get_running_members(self) -> list[str]:
        status = self.cluster_status()
        members = status.get("members", []) if status else []
        running = [member.get("name") for member in members if member.get("state") in HEALTHY_STATES]
        if running:
            return [name for name in running if name]

        fallback = []
        for node_name in self._all_node_names():
            member_status = self.patroni_status(node_name)
            if member_status and member_status.get("state") in HEALTHY_STATES:
                fallback.append(member_status.get("name"))
        return [name for name in fallback if name]

    def wait_for_healthy(self, expected_members: int = 3, timeout: int = 300) -> bool:
        deadline = time.time() + timeout
        last_status = None
        while time.time() < deadline:
            # Use a single cluster_status call per iteration so leader and member
            # data come from the same consistent snapshot (avoids false-positives
            # from concurrent API calls to different nodes in a transitioning cluster).
            last_status = self.cluster_status()
            if last_status:
                members = last_status.get("members", [])
                leader_name = next(
                    (m.get("name") for m in members if m.get("role") in {"leader", "master", "primary"}),
                    None,
                )
                running = [m.get("name") for m in members if m.get("state") in HEALTHY_STATES]
                if leader_name and len(set(running)) >= expected_members:
                    # Verify the leader is actually reachable via SQL before
                    # declaring the cluster healthy. Patroni serves stale DCS
                    # data when etcd has no quorum (dead members may appear
                    # "running" in the cached view for 90+ seconds). Without
                    # this check, exec_sql would target the dead cached leader.
                    leader_ip = leader_name.replace("node-", "").replace("-", ".")
                    try:
                        with closing(psycopg2.connect(
                            host=leader_ip,
                            port=5432,
                            dbname="postgres",
                            user="postgres",
                            password="supersecretpassword",
                            connect_timeout=5,
                            sslmode="require",
                        )) as conn:
                            conn.autocommit = True
                            with conn.cursor() as cur:
                                cur.execute("SELECT pg_is_in_recovery(), current_setting('transaction_read_only')")
                                writable = cur.fetchone() == (False, "off")
                        if writable:
                            # DCS membership can be cached during quorum loss.
                            # Count only peers whose own REST endpoint confirms
                            # a currently running PostgreSQL instance.
                            live = set()
                            for node_name in self._all_node_names():
                                info = self.patroni_status(node_name)
                                if info and info.get("state") in HEALTHY_STATES:
                                    member_name = info.get("name") or info.get("patroni", {}).get("name")
                                    if member_name:
                                        live.add(member_name)
                            if leader_name in live and len(live) >= expected_members and self._failover_ready():
                                return True
                    except psycopg2.Error:
                        pass  # leader not yet reachable, keep waiting
            time.sleep(5)
        raise TimeoutError(
            f"Cluster did not become healthy within {timeout}s. Last status: {last_status}"
        )

    def wait_for_leader_change(self, old_leader: str, timeout: int = 120) -> str:
        deadline = time.time() + timeout
        while time.time() < deadline:
            new_leader = self.get_leader()
            if new_leader and new_leader != old_leader:
                return new_leader
            time.sleep(5)
        raise TimeoutError(f"Leader did not change from {old_leader} within {timeout}s")

    def kill_node(self, node_name: str) -> None:
        self._container(node_name).stop(timeout=0)

    def start_node(self, node_name: str) -> None:
        self._container(node_name).start()

    def pause_node(self, node_name: str) -> None:
        self._container(node_name).pause()

    def unpause_node(self, node_name: str) -> None:
        self._container(node_name).unpause()

    def spawn_fresh_node(self, node_name: str, base_env_from: str = "postgres-node1", *, image_ref: str | None = None, env_overrides: dict[str, str] | None = None, keep_data: bool = False) -> None:
        """Start an extra member. With ``keep_data`` its PostgreSQL data, etcd and certificates are in volumes of
        its own, as a compose member's are, and a later call with ``keep_data`` starts a new container on them.

        It is given neither the cluster's identity nor its PostgreSQL major, which no owner has to name."""
        cfg = self._config_for(node_name)
        base_container = self._container(base_env_from)
        image = base_container.image
        env = {
            key: value
            for item in base_container.attrs["Config"].get("Env", [])
            if "=" in item
            for key, value in [item.split("=", 1)]
        }

        for key in ("EXPECTED_POSTGRES_SYSTEM_ID", "POSTGRES_MAJOR"):
            env.pop(key, None)
        if env.get("MEMBER_ADDRESS"):  # blank: the members ask hostinfo
            env["MEMBER_ADDRESS"] = cfg.ip
        env.update(env_overrides or {})

        try:
            stale = self.docker_client.containers.get(cfg.container_name)
            stale.remove(force=True)
        except NotFound:
            pass

        container = self.docker_client.containers.create(
            image=image_ref or image.id,
            name=cfg.container_name,
            hostname=cfg.container_name,
            environment=env,
            volumes={f"{cfg.container_name}-{kind}": {"bind": path, "mode": "rw"}
                     for kind, path in KEPT_VOLUMES.items()} if keep_data else None,
        )
        # Disconnect from the default bridge network before starting so that
        # `hostname -i` inside the container returns only the cluster network IP.
        # Without this, Docker attaches the bridge first and hostname -i returns
        # the bridge IP (172.17.0.x) as MEMBER_ADDRESS, causing wrong etcd peer URLs.
        try:
            bridge = self.docker_client.networks.get("bridge")
            bridge.disconnect(container)
        except Exception:
            pass  # Not connected to bridge or bridge doesn't exist

        network = self.docker_client.networks.get(NETWORK_NAME)
        network.connect(container, ipv4_address=cfg.ip)
        container.start()
        self.dynamic_nodes.add(node_name)

    def retire_fenced_nodes(self, ips: list[str]) -> None:
        """Operator action: caller has stopped/fenced every listed node."""
        addition = "\nFENCED_FORMER_MEMBER_ADDRESSES='" + ",".join(ips) + "'\n"
        script = (
            "from pathlib import Path; p=Path('/etc/cluster_env'); "
            "p.write_text(p.read_text()+" + repr(addition) + ")"
        )
        for name in self._all_node_names():
            container = self._container(name)
            container.reload()
            if container.status != "running":
                continue
            deadline = time.time() + 90
            while time.time() < deadline:
                ready = container.exec_run(["test", "-s", "/etc/cluster_env"])
                if ready.exit_code == 0:
                    stopped = container.exec_run(["supervisorctl", "stop", "updater"])
                    if stopped.exit_code == 0 or b"not running" in stopped.output:
                        break
                time.sleep(1)
            else:
                raise TimeoutError(f"{name} did not finish agent initialization")
            result = container.exec_run(["python3", "-c", script])
            assert result.exit_code == 0, result.output
            result = container.exec_run(["supervisorctl", "start", "updater"])
            assert result.exit_code == 0, result.output

    def remove_fresh_node(self, node_name: str) -> None:
        cfg = self._config_for(node_name)
        try:
            container = self.docker_client.containers.get(cfg.container_name)
            container.remove(force=True)
        except NotFound:
            pass
        for kind in KEPT_VOLUMES:
            try:
                self.docker_client.volumes.get(f"{cfg.container_name}-{kind}").remove(force=True)
            except NotFound:
                pass
        self.dynamic_nodes.discard(node_name)

    def cleanup_dynamic(self) -> None:
        for node_name in list(self.dynamic_nodes):
            self.remove_fresh_node(node_name)

    def etcd_cmd(self, node_name: str, *args: str, retries: int = 5, retry_delay: float = 3.0) -> str:
        """Run an etcdctl v3 command inside a container and return stdout.

        Retries on transient deadline-exceeded errors that can occur when etcd
        is still bootstrapping or electing a leader (typically within the first
        ~30 seconds after cluster start).
        """
        cfg = self._config_for(node_name)
        container = self._container(node_name)
        ssl_flags = [
            "--cert=/etc/ssl/cluster/etcd/client.crt",
            "--key=/etc/ssl/cluster/etcd/client.key",
            "--cacert=/etc/ssl/cluster/ca/ca.crt",
        ]
        endpoint = f"https://127.0.0.1:{cfg.etcd_client_port}"
        # Use longer timeouts than the etcdctl defaults (dial=2s, cmd=5s) to
        # avoid spurious failures on loaded CI hosts.
        cmd = (
            ["etcdctl", "--endpoints", endpoint, "--dial-timeout=10s", "--command-timeout=15s"]
            + ssl_flags
            + list(args)
        )
        env = {}
        last_err: Optional[RuntimeError] = None
        for attempt in range(retries):
            # demux=True keeps stdout and stderr separate. etcdctl's client emits
            # transient retry warnings (e.g. "request timed out", later retried
            # successfully) to stderr even when the command ultimately exits 0;
            # merging them would corrupt the returned key value.
            exit_code, output = container.exec_run(cmd, environment=env, demux=True)
            stdout_b, stderr_b = output if isinstance(output, tuple) else (output, None)
            stdout = stdout_b.decode().strip() if stdout_b else ""
            stderr = stderr_b.decode().strip() if stderr_b else ""
            if exit_code == 0:
                return stdout
            detail = stderr or stdout
            last_err = RuntimeError(f"etcdctl {args} on {node_name} failed (exit {exit_code}): {detail}")
            if attempt < retries - 1 and "deadline exceeded" in detail.lower():
                time.sleep(retry_delay)
                continue
            raise last_err
        raise last_err  # unreachable but satisfies type checker

    def etcd_leader_changes(self, node_name: str) -> Optional[int]:
        """etcd's count of leader changes seen by this member since it started."""
        exit_code, output = self._container(node_name).exec_run([
            "curl", "-s", "--max-time", "5",
            "--cert", "/etc/ssl/cluster/etcd/client.crt",
            "--key", "/etc/ssl/cluster/etcd/client.key",
            "--cacert", "/etc/ssl/cluster/ca/ca.crt",
            f"https://127.0.0.1:{self._config_for(node_name).etcd_client_port}/metrics",
        ])
        if exit_code != 0:
            return None
        for line in output.decode(errors="replace").splitlines():
            if line.startswith("etcd_server_leader_changes_seen_total "):
                return int(float(line.split()[1]))
        return None

    def etcd_get(self, node_name: str, key: str) -> str:
        """Read an etcd v3 key value from a container."""
        return self.etcd_cmd(node_name, "get", "--print-value-only", key)

    def etcd_set(self, node_name: str, key: str, value: str) -> None:
        """Write an etcd v3 key value from a container."""
        self.etcd_cmd(node_name, "put", key, value)

    def wait_for_etcd_ready(self, node_name: str, timeout: int = 60) -> None:
        """Block until etcd on node_name serves client gRPC requests.

        wait_for_healthy only checks the Patroni HTTP+SQL path; this is needed
        before any direct etcd_get/etcd_set call to avoid DeadlineExceeded
        errors during the first few seconds after cluster startup.
        """
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                self.etcd_cmd(node_name, "endpoint", "health", retries=1)
                return
            except RuntimeError:
                time.sleep(2)
        raise TimeoutError(f"etcd on {node_name} not ready within {timeout}s")

    def volume_sh(self, node_name: str, script: str) -> str:
        """What ``script`` prints when run as root on the member's volumes, whether the member runs or not."""
        container = self._container(node_name)
        return self.docker_client.containers.run(
            container.image.id, ["-ec", script], entrypoint="sh", user="root",
            volumes_from=[container.id], network_mode="none", remove=True).decode().strip()

    def data_dir(self, node_name: str) -> str:
        """Where the member keeps its cluster: the volume's root, or pg<major>/ in it."""
        return self._container(node_name).exec_run(["sh", "-c", DATA_DIR]).output.decode().strip()

    def control_position(self, node_name: str) -> int:
        """How far pg_control says this replica's data reaches; what it has received can be far beyond."""
        control = self._container(node_name).exec_run(["sh", "-c", f"d=$({DATA_DIR}); "
                                                       "/usr/lib/postgresql/$(cat $d/PG_VERSION)/bin/pg_controldata $d"])
        found = re.search(r"^Minimum recovery ending location: +([0-9A-F]+)/([0-9A-F]+)$", control.output.decode(), re.M)
        assert found, f"{node_name}: no recovery position in {control.output!r}"
        return int(found[1], 16) << 32 | int(found[2], 16)

    def former_members(self, node_name: str) -> list[str]:
        """The addresses this member's agent has recorded as replaced."""
        history = self._container(node_name).exec_run(["sh", "-c", f"cat $({DATA_DIR})/.flux-agent/cluster.json"])
        return json.loads(history.output).get("former", []) if history.exit_code == 0 else []

    def lose_etcd(self, node_names: list[str]) -> None:
        """Every member's etcd state gone at once, PostgreSQL's data kept, and the containers restarted.

        etcd stops everywhere before any container does, so nobody is elected on the way.
        """
        for name in node_names:
            self._container(name).exec_run(["supervisorctl", "stop", "updater", "etcd"])
        for name in node_names:
            wiped = self._container(name).exec_run(["sh", "-c", "find /var/lib/etcd -mindepth 1 -delete; ls -A /var/lib/etcd"])
            assert wiped.exit_code == 0 and not wiped.output, f"{name} kept etcd state: {wiped.output!r}"
        for name in node_names:
            self._container(name).kill()
        for name in node_names:
            self._container(name).start()

    def get_pg_system_id(self, node_name: str) -> Optional[str]:
        """Return the PG database_system_identifier from the Patroni API."""
        status = self.patroni_status(node_name)
        if status:
            return status.get("database_system_identifier")
        return None

    def wait_for_pg_system_id(self, node_name: str, timeout: int = 180) -> str:
        """The member's system identifier, once its Patroni answers: a member
        moving into the versioned layout stops Patroni while it moves."""
        deadline = time.time() + timeout
        while not (found := self.get_pg_system_id(node_name)):
            if time.time() > deadline:
                raise TimeoutError(f"{node_name}'s Patroni did not answer within {timeout}s")
            time.sleep(2)
        return found

    def exec_sql(self, query: str, dbname: str = "postgres") -> list:
        deadline = time.time() + 120
        last_error: Exception | None = None
        while time.time() < deadline:
            leader_name = self.get_leader()
            if not leader_name:
                time.sleep(2)
                continue

            leader_ip = leader_name.replace("node-", "").replace("-", ".")
            try:
                with closing(psycopg2.connect(
                    host=leader_ip,
                    port=5432,
                    dbname=dbname,
                    user="postgres",
                    password="supersecretpassword",
                    connect_timeout=10,
                    sslmode="require",
                )) as connection:
                    connection.autocommit = True
                    with connection.cursor() as cursor:
                        cursor.execute(query)
                        if cursor.description:
                            return cursor.fetchall()
                        return []
            except psycopg2.Error as exc:
                last_error = exc
                time.sleep(2)

        raise RuntimeError(f"SQL execution failed: {last_error}")
