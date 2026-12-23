"""The former names of settings: one table for the image and the harness, each name in the README."""
from __future__ import annotations

import re
from pathlib import Path

import pytest

from tests.helpers.former_names import FORMER_NAMES, in_former_names

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(autouse=True)
def reset_mock_api():
    yield


def _the_images_table() -> dict[str, list[str]]:
    source = (ROOT / "internal/config/names.go").read_text()
    table = source[source.index("var formerNames = map[string][]string{"):]
    table = table[:table.index("\n}\n")]
    return {name: re.findall(r'"([A-Z0-9_]+)"', formers) for name, formers in re.findall(r'"([A-Z0-9_]+)":\s*\{([^}]*)\}', table)}


def test_the_harness_and_the_image_have_the_same_former_names():
    assert _the_images_table() == FORMER_NAMES


def test_the_readme_names_every_former_name_beside_todays():
    readme = (ROOT / "README.md").read_text()
    rows = {m.group(1): m.group(0) for m in re.finditer(r"^\| ((?:`[A-Z][A-Z0-9_]+`(?:, )?)+) \|.*$", readme, re.M)}
    for name, formers in FORMER_NAMES.items():
        row = next((text for names, text in rows.items() if f"`{name}`" in names), "")
        assert row, f"the README has no row for {name}"
        for former in formers:
            assert f"`{former}`" in row, f"the README's row for {name} does not name {former}"


def test_a_spec_in_former_names_sets_each_setting_under_its_former_name_only():
    spec = {"TLS_ENABLED": "true", "CREATE_CLUSTER_WHEN_EMPTY": "true", "POSTGRES_DB": "app", "MEMBER_ADDRESS": "172.20.0.10",
            "RECONCILE_INTERVAL_SECONDS": ""}
    assert in_former_names(spec) == {"SSL_ENABLED": "true", "TLS_ENABLED": "", "AUTO_BOOTSTRAP_IF_FRESH": "true",
                                     "CREATE_CLUSTER_WHEN_EMPTY": "", "MY_IP": "172.20.0.10"}
