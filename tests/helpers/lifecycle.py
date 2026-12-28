import json
import re
import subprocess
from contextlib import contextmanager
from pathlib import Path

from tests.helpers.cluster import APP_NAME, ip


def start_new_cluster(project_dir, compose_cmd):
    """Only the harness authorizes initdb; all running services get the pin.

    A previous module's pin is dropped wherever it sits in compose_cmd, so a
    module override added after it is kept; the new pin is added last.
    """
    pin = project_dir / ".pytest_cache" / "cluster-pin.json"
    base = []
    i = 0
    while i < len(compose_cmd):
        if compose_cmd[i:i + 2] == ["-f", str(pin)]:
            i += 2
            continue
        base.append(compose_cmd[i])
        i += 1
    result = subprocess.run(
        # Without --no-deps: the Flux API (the mock) answers whether the spec is encrypted.
        base + ["run", "--rm", "-e", f"APP_NAME={APP_NAME}", "-e", f"MEMBER_ADDRESS={ip(10)}", "postgres-node1", "sh", "-ec",
                'umask 077; openssl rand -hex 32 > /tmp/create-token; '
                '/app/flux-agent create-cluster --confirm-new-cluster "$APP_NAME" '
                '--operator-token-file /tmp/create-token'],
        cwd=project_dir, check=False, text=True, capture_output=True,
    )
    if result.returncode != 0:
        raise RuntimeError(f"explicit creation failed (exit {result.returncode}): {result.stderr}{result.stdout}")
    found = re.search(r"EXPECTED_POSTGRES_SYSTEM_ID=(\d+)", result.stdout)
    if not found:
        raise RuntimeError("explicit creation did not return a PostgreSQL identity: " + result.stdout)
    pin.parent.mkdir(exist_ok=True)
    pin.write_text(json.dumps({"services": {
        f"postgres-node{i}": {"environment": {"EXPECTED_POSTGRES_SYSTEM_ID": found.group(1)}}
        for i in range(1, 4)
    }}))
    compose_cmd[:] = base + ["-f", str(pin)]
    subprocess.run(compose_cmd + ["up", "-d", "--no-build"], cwd=project_dir, check=True)


@contextmanager
def cluster_with(project_dir, compose_cmd, name=None, services=None, *, override=None, replaces_pin=False,
                 former_names=False, start=start_new_cluster):
    """A new cluster of its own for a module or a case, gone again at the end.

    ``services`` is what the members get on top of the suite's compose files, written to ``.pytest_cache/<name>.json``;
    ``override`` names such a file that is already written. The file is what the caller is given, to change the spec
    of the running cluster. ``replaces_pin`` drops the identity pin an earlier cluster left at the end of
    ``compose_cmd``; ``former_names`` gives the settings as a spec written for an earlier image does; ``start`` brings
    the cluster up, where a case needs another way than the operator's creation.
    """
    previous = compose_cmd[:]
    if services is not None:
        override = Path(project_dir) / ".pytest_cache" / f"{name}.json"
        override.parent.mkdir(exist_ok=True)
        override.write_text(json.dumps({"services": services}))
    if override is not None:
        pin = Path(project_dir) / ".pytest_cache" / "cluster-pin.json"
        base = previous[:-2] if replaces_pin and previous[-2:] == ["-f", str(pin)] else previous
        compose_cmd[:] = base + ["-f", str(override)]
    if former_names:
        from tests.helpers.former_names import former_names_overlay
        compose_cmd += ["-f", str(former_names_overlay(project_dir, compose_cmd, f"former-names-{name}"))]
    try:
        subprocess.run(compose_cmd + ["down", "-v", "--remove-orphans"], cwd=project_dir, check=True)
        start(project_dir, compose_cmd)
        yield override
    finally:
        subprocess.run(compose_cmd + ["down", "-v", "--remove-orphans"], cwd=project_dir, check=False)
        compose_cmd[:] = previous
