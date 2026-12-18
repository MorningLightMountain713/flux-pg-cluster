"""A member's logs, saved from its container for a test's evidence."""
from __future__ import annotations

import io
import tarfile
from pathlib import Path

from tests.helpers.layout import DATA_DIR


def save_member_logs(container, target: Path) -> None:
    """Write the container's whole docker log, its supervisor logs and, while it
    runs, PostgreSQL's log directory under ``target``. The archive API reads a
    stopped or killed member's files too."""
    target.mkdir(parents=True, exist_ok=True)
    (target / "docker.log").write_bytes(container.logs())
    stream, _ = container.get_archive("/var/log/supervisor")
    with tarfile.open(fileobj=io.BytesIO(b"".join(stream))) as tar:
        tar.extractall(target, filter="data")
    container.reload()
    if container.status == "running":
        archive = container.exec_run(["sh", "-c", f"tar -cf - $({DATA_DIR})/log 2>/dev/null"])
        if archive.output:
            with tarfile.open(fileobj=io.BytesIO(archive.output)) as tar:
                tar.extractall(target, filter="data")
