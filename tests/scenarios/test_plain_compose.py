"""``docker compose up`` on the repository's compose file alone forms a cluster.

The suite's other cases add ``docker-compose.test.yml``. This one starts what the
README's first command starts, with two differences that let it run beside other
clusters on one host: no port is published, and the mock API's list of members
names this run's network (``PGC_NET``) where the file names 172.20.
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import time

import pytest

MEMBERS = ("postgres-node1", "postgres-node2", "postgres-node3")


@pytest.fixture(autouse=True)
def reset_mock_api():
    # The suite's mock API is not part of this cluster.
    yield


@pytest.mark.timeout(1500)
def test_docker_compose_up_forms_a_cluster(project_dir, docker_client):
    net = os.environ.get("PGC_NET", "172.20")
    project = os.environ.get("PGC_PROJECT", "flux-pg-cluster")
    cache = project_dir / ".pytest_cache"
    cache.mkdir(exist_ok=True)
    mock = cache / "plain-mock-api"
    shutil.rmtree(mock, ignore_errors=True)
    shutil.copytree(project_dir / "mock-api", mock, ignore=shutil.ignore_patterns("__pycache__"))
    listed = 0
    for path in (mock / "apps" / "location").glob("*.json"):
        text = path.read_text()
        listed += text.count("172.20.")
        path.write_text(text.replace("172.20.", net + "."))
    assert listed, "the mock API's lists name no member on 172.20: the case starts another cluster than the file's"
    overlay = cache / "plain.yml"
    overlay.write_text(
        "services:\n"
        "  mock-api:\n"
        "    ports: !reset []\n"
        "    volumes: !override\n"
        "      - ./nginx/nginx.conf:/etc/nginx/nginx.conf:ro\n"
        f"      - {mock}:/usr/share/nginx/html:ro\n"
        + "".join(f"  {name}:\n    ports: !reset []\n" for name in MEMBERS))
    compose = ["docker", "compose", "-f", "docker-compose.yml", "-f", str(overlay)]
    subprocess.run(compose + ["down", "-v", "--remove-orphans"], cwd=project_dir, check=False)
    try:
        subprocess.run(compose + ["up", "-d", "--build"], cwd=project_dir, check=True)
        first = docker_client.containers.get(f"{project}-{MEMBERS[0]}-1")
        deadline = time.monotonic() + 900
        members: list[dict] = []
        while True:
            answer = first.exec_run(["curl", "-sk", "--max-time", "5", "https://127.0.0.1:8008/cluster"])
            try:
                members = json.loads(answer.output).get("members", [])
            except ValueError:
                members = []
            roles = [m.get("role") for m in members]
            if len(members) == 3 and roles.count("leader") == 1 and \
                    sum(m.get("state") == "streaming" for m in members) == 2:
                break
            assert time.monotonic() < deadline, f"no leader with two streaming replicas after 900 s: {members}"
            time.sleep(5)
        assert {m["host"] for m in members} == {f"{net}.0.{n}" for n in (10, 11, 12)}, members
    finally:
        subprocess.run(compose + ["down", "-v", "--remove-orphans"], cwd=project_dir, check=False)
