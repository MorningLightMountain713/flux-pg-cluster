"""Every setting the image reads is documented and proven by a named test."""
from __future__ import annotations

import re
from pathlib import Path

import pytest

from tests.helpers.settings import INTERNAL, PROVEN_BY

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(autouse=True)
def reset_mock_api():
    yield


def _read_by_the_image() -> set[str]:
    call = re.compile(r'\b(?:env|envInt|envBool|env(?:Str|Int|Int64|Bool)Or|value|os\.Getenv|os\.LookupEnv)\(\s*"([A-Z][A-Z0-9_]+)"')
    sources = [p for d in ("cmd", "internal") for p in (ROOT / d).rglob("*.go") if not p.name.endswith("_test.go")]
    return {name for p in sources for name in call.findall(p.read_text())}


def _documented() -> set[str]:
    rows = re.findall(r"^\| ((?:`[A-Z][A-Z0-9_]+`(?:, )?)+) \|", (ROOT / "README.md").read_text(), re.M)
    return {name for row in rows for name in re.findall(r"`([A-Z0-9_]+)`", row)}


def test_every_setting_the_image_reads_is_registered_once():
    assert not set(PROVEN_BY) & set(INTERNAL)
    assert _read_by_the_image() == set(PROVEN_BY) | set(INTERNAL)


def test_the_readme_names_the_owners_settings_and_no_others():
    assert _documented() == set(PROVEN_BY)


@pytest.mark.parametrize("name", sorted(PROVEN_BY))
def test_the_named_test_exists_and_is_about_the_setting(name):
    path, _, function = PROVEN_BY[name].partition("::")
    source = (ROOT / path).read_text()
    assert re.search(rf"\b{name}\b", source), f"{path} never mentions {name}"
    if function:
        assert re.search(rf"^def {function}\(", source, re.M), f"{path} has no {function}"
