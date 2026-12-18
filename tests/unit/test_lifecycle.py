"""The selected PostgreSQL variant must survive explicit cluster creation."""

import json
from types import SimpleNamespace

import pytest

from tests.helpers.lifecycle import start_new_cluster


@pytest.fixture(autouse=True)
def reset_mock_api():
    yield


@pytest.mark.parametrize("major", ["14", "15", "18"])
@pytest.mark.parametrize("previous_cluster", [False, True])
def test_creation_uses_selected_variant_without_previous_identity(tmp_path, monkeypatch, major, previous_cluster):
    base = ["docker", "compose", "-f", "docker-compose.yml", "-f", "docker-compose.test.yml"]
    if major != "14":
        base += ["-f", f"docker-compose.pg{major}-smoke.yml"]
    pin = tmp_path / ".pytest_cache" / "cluster-pin.json"
    command = base + (["-f", str(pin)] if previous_cluster else [])
    calls = []

    def run(args, **kwargs):
        calls.append(args)
        return SimpleNamespace(returncode=0, stdout="EXPECTED_POSTGRES_SYSTEM_ID=123456789\n", stderr="")

    monkeypatch.setattr("tests.helpers.lifecycle.subprocess.run", run)
    start_new_cluster(tmp_path, command)

    assert calls[0][:len(base)] == base
    assert str(pin) not in calls[0]
    assert calls[1] == base + ["-f", str(pin), "up", "-d", "--no-build"]
    assert command == base + ["-f", str(pin)]
    environments = json.loads(pin.read_text())["services"]
    assert all(service["environment"]["EXPECTED_POSTGRES_SYSTEM_ID"] == "123456789" for service in environments.values())


def test_creation_drops_a_previous_identity_before_a_module_override(tmp_path, monkeypatch):
    base = ["docker", "compose", "-f", "docker-compose.yml", "-f", "docker-compose.test.yml"]
    pin = tmp_path / ".pytest_cache" / "cluster-pin.json"
    override = ["-f", str(tmp_path / ".pytest_cache" / "module.json")]
    command = base + ["-f", str(pin)] + override
    calls = []

    def run(args, **kwargs):
        calls.append(args)
        return SimpleNamespace(returncode=0, stdout="EXPECTED_POSTGRES_SYSTEM_ID=123456789\n", stderr="")

    monkeypatch.setattr("tests.helpers.lifecycle.subprocess.run", run)
    start_new_cluster(tmp_path, command)

    assert calls[0][:len(base) + 2] == base + override
    assert str(pin) not in calls[0]
    assert command == base + override + ["-f", str(pin)]


def test_a_refused_creation_reports_what_the_agent_said(tmp_path, monkeypatch):
    def run(args, **kwargs):
        return SimpleNamespace(returncode=1, stdout="", stderr="cluster creation refused: the reason\n")

    monkeypatch.setattr("tests.helpers.lifecycle.subprocess.run", run)
    with pytest.raises(RuntimeError, match="cluster creation refused: the reason"):
        start_new_cluster(tmp_path, ["docker", "compose"])
