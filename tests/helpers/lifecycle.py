import json
import re
import subprocess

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
        base + ["run", "--rm", "postgres-node1", "sh", "-ec",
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
