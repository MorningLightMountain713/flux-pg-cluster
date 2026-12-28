"""--timers production runs every timer the test compose file shortens at the image's own value."""
from __future__ import annotations

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
NOT_TIMERS = {"MEMBER_ADDRESS", "POSTGRES_MAJOR", "ALLOW_PG_DATA_WIPE"}


@pytest.fixture(autouse=True)
def reset_mock_api():
    yield


def _environments(path: str) -> dict[str, dict[str, str]]:
    """Each member's environment in a compose file whose values are all quoted."""
    out: dict[str, dict[str, str]] = {}
    member = None
    for line in (ROOT / path).read_text().splitlines():
        if service := re.fullmatch(r"  (\S+):", line):
            member = service[1] if service[1].startswith("postgres-node") else None
        elif member and (item := re.fullmatch(r'      ([A-Z_]+): "(.*)"', line)):
            out.setdefault(member, {})[item[1]] = item[2]
    return out


def test_no_timer_stays_at_the_suites_speed():
    short, production = _environments("docker-compose.test.yml"), _environments("tests/compose/timers-production.yml")
    assert len(short) == 3 and short.keys() == production.keys()
    for member, env in short.items():
        assert env.keys() - NOT_TIMERS == production[member].keys(), member


def test_the_numbers_are_the_images_own():
    config = (ROOT / "internal/config/config.go").read_text()
    for env in _environments("tests/compose/timers-production.yml").values():
        for name, value in env.items():
            if value:
                assert re.search(rf'envInt\("{name}", {value}\)', config), f"{name} is not {value} in the image"
