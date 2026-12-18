"""A member starts only from an encrypted (enterprise) specification.

The specification carries the database passwords and the passphrase every key
of the cluster derives from. With the Flux API serving the app's specification
in the clear, a member that restarts refuses to start; once it is encrypted
again, the member starts and rejoins.
"""
from __future__ import annotations

import time

import pytest

from tests.helpers.cluster import BASE_NODES


@pytest.mark.timeout(1200)
def test_member_refuses_to_start_from_a_public_specification(cluster, mock_api):
    cluster.wait_for_healthy(expected_members=3, timeout=480)
    node = list(BASE_NODES)[2]
    container = cluster._container(node)
    try:
        mock_api.set_spec_public(True)
        container.restart(timeout=30)
        # Docker restarts the refusing member again and again (restart: unless-stopped).
        deadline = time.time() + 180
        while "refusing to start" not in (log := container.logs().decode(errors="replace")):
            assert time.time() < deadline, f"{node} did not refuse a public specification"
            time.sleep(3)
        assert "specification is public" in log, log[-1500:]
        for _ in range(10):
            assert cluster.patroni_status(node) is None, f"{node}'s Patroni runs from a public specification"
            time.sleep(3)
    finally:
        mock_api.set_spec_public(False)
    container.reload()
    if container.status != "running":
        container.start()
    cluster.wait_for_healthy(expected_members=3, timeout=600)
