"""A container starts without the socket lock files of the one before it.

/run/postgresql lives in the container's filesystem and survives a restart,
while process IDs start again from 1: a lock file naming a process ID that
something else in the new container holds keeps every postmaster from starting
("lock file .s.PGSQL.5432.lock already exists"). A replica is stopped, lock
files are left in its socket directory (one on a port nothing uses, as a
marker), and it is started: none may be left, and it must rejoin.
"""
from __future__ import annotations

import io
import tarfile

import pytest

from tests.helpers.cluster import BASE_NODES
from tests.helpers.measure import node_for_member


def _lock_files(uid: int, gid: int) -> bytes:
    """Lock files as a postmaster leaves them: owned by postgres, naming PID 1, alive in every container."""
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tar:
        for name in (".s.PGSQL.5432.lock", ".s.PGSQL.59999.lock"):
            data = b"1\n/run/postgresql\n"
            info = tarfile.TarInfo(name)
            info.size, info.mode, info.uid, info.gid = len(data), 0o600, uid, gid
            tar.addfile(info, io.BytesIO(data))
    return buf.getvalue()


@pytest.mark.timeout(1200)
def test_a_container_starts_without_the_last_ones_socket_locks(cluster):
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    replica = next(n for n in BASE_NODES if n != node_for_member(cluster.get_leader()))
    container = cluster._container(replica)
    uid, gid = (int(container.exec_run(["id", flag, "postgres"]).output.decode().strip()) for flag in ("-u", "-g"))
    container.stop(timeout=10)
    assert container.put_archive("/run/postgresql", _lock_files(uid, gid))
    container.start()
    cluster.wait_for_healthy(expected_members=3, timeout=600)
    left = container.exec_run(["sh", "-c", "ls -a /run/postgresql"]).output.decode()
    assert ".s.PGSQL.59999.lock" not in left, f"a lock file from before the start was left: {left}"
