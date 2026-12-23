"""The Elle checker flags a history with a known anomaly, and passes a clean one.

Runs only where the elle-cli image is built (the runner on the docker host);
without it the cluster scenario's green would prove nothing.
"""
from __future__ import annotations

import os
import subprocess

import pytest

from tests.helpers.elle import ELLE_IMAGE, run_elle

CLEAN = """{:index 0 :type :invoke :process 0 :time 1 :f :txn :value [[:append 1 1]]}
{:index 1 :type :ok :process 0 :time 2 :f :txn :value [[:append 1 1]]}
{:index 2 :type :invoke :process 1 :time 3 :f :txn :value [[:r 1 nil]]}
{:index 3 :type :ok :process 1 :time 4 :f :txn :value [[:r 1 [1]]]}
"""

# Two reads of key 1 that disagree on the order of its appends: no serial order
# explains both, whatever the model.
INCOMPATIBLE = """{:index 0 :type :invoke :process 0 :time 1 :f :txn :value [[:append 1 1]]}
{:index 1 :type :ok :process 0 :time 2 :f :txn :value [[:append 1 1]]}
{:index 2 :type :invoke :process 1 :time 3 :f :txn :value [[:append 1 2]]}
{:index 3 :type :ok :process 1 :time 4 :f :txn :value [[:append 1 2]]}
{:index 4 :type :invoke :process 2 :time 5 :f :txn :value [[:r 1 nil]]}
{:index 5 :type :ok :process 2 :time 6 :f :txn :value [[:r 1 [1 2]]]}
{:index 6 :type :invoke :process 3 :time 7 :f :txn :value [[:r 1 nil]]}
{:index 7 :type :ok :process 3 :time 8 :f :txn :value [[:r 1 [2 1]]]}
"""


@pytest.fixture(autouse=True)
def reset_mock_api():
    # No cluster: this checks the checker.
    yield


@pytest.fixture(scope="module")
def elle_image():
    if subprocess.run(["docker", "image", "inspect", ELLE_IMAGE], capture_output=True).returncode != 0:
        pytest.skip(f"{ELLE_IMAGE} is not built (tests/runner/Dockerfile.elle)")


@pytest.mark.parametrize("history,valid", [(CLEAN, True), (INCOMPATIBLE, False)], ids=["clean", "incompatible-order"])
def test_elle_judges_known_histories(elle_image, tmp_path_factory, history, valid):
    # The history must be on a path the docker host can mount: the repository.
    from tests.helpers.timeline import RESULTS_DIR
    RESULTS_DIR.mkdir(exist_ok=True)
    path = RESULTS_DIR / f"elle-control-{'clean' if valid else 'anomaly'}.edn"
    path.write_text(history)
    got, output = run_elle(path)
    assert got is valid, output
    # What the checker writes is the caller's to remove: a run's directory is replaced by the next run of its lane.
    out_dir = path.parent / (path.stem + "-elle")
    others = [str(f) for f in [out_dir, *out_dir.rglob("*")] if f.stat().st_uid != os.getuid()]
    assert not others, f"the checker left files of another user: {others[:5]}"
