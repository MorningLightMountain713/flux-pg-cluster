"""Shell tests for where a member's PostgreSQL data lives.

A cluster created before the versioned layout keeps its data at the volume's
mount; a newer one in pg<major>/ inside it. Every check here looks in both.
"""
MOUNT = "/var/lib/postgresql/data"
_CANDIDATES = f"{MOUNT}/global/pg_control {MOUNT}/pg*/global/pg_control"

# Exits 0 when the volume holds no initialized cluster anywhere.
NO_CLUSTER = f"! ls {_CANDIDATES} >/dev/null 2>&1"

# Prints the member's data directory (the one holding PG_VERSION).
DATA_DIR = f"dirname $(ls -d {MOUNT}/PG_VERSION {MOUNT}/pg*/PG_VERSION 2>/dev/null | head -1)"
