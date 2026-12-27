"""tests/lanes.txt names every scenario file, and nothing that is not there."""
from __future__ import annotations

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(autouse=True)
def reset_mock_api():
    yield


def _lanes() -> dict[str, str]:
    lanes = {}
    for line in (ROOT / "tests/lanes.txt").read_text().splitlines():
        if line and not line.startswith("#"):
            name, _, args = line.partition("|")
            assert name not in lanes, f"the lane {name} is listed twice"
            lanes[name] = args
    return lanes


def test_every_lane_is_named_for_its_kind_and_runs_files_that_exist():
    for name, args in _lanes().items():
        assert re.fullmatch(r"[npm]-[a-z0-9-]+", name), name
        files = re.findall(r"tests/scenarios/\S+\.py", args)
        assert files, f"the lane {name} runs no scenario file"
        for path in files:
            assert (ROOT / path).is_file(), f"the lane {name} names {path}, which is not there"


def test_every_scenario_file_is_in_a_lane():
    in_a_lane = {path for args in _lanes().values() for path in re.findall(r"tests/scenarios/\S+\.py", args)}
    there = {str(p.relative_to(ROOT)) for p in (ROOT / "tests/scenarios").glob("test_*.py")}
    assert there - in_a_lane == set()


def test_every_go_test_is_in_a_file_go_runs():
    """Go runs the tests of *_test.go alone; in another file they compile into the product and never run."""
    root = Path(__file__).resolve().parents[2]
    stray = [str(f.relative_to(root)) for d in ("cmd", "internal") for f in (root / d).rglob("*.go")
             if not f.name.endswith("_test.go") and "\nfunc Test" in f.read_text()]
    assert not stray, f"tests that never run: {stray}"
