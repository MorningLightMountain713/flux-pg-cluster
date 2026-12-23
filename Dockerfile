# syntax=docker/dockerfile:1
FROM golang:1.27.5-alpine AS gobuild
WORKDIR /src
COPY go.mod ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags "-s -w -X github.com/RunOnFlux/flux-pg-cluster/internal/version.Number=$(cat VERSION)" -o /out/flux-agent ./cmd/flux-agent

# Build an isolated Python environment; installation tools stay out of runtime.
FROM ubuntu:24.04 AS pythonbuild
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
    python3 python3-venv ca-certificates git \
    && rm -rf /var/lib/apt/lists/*
COPY requirements-runtime.txt /tmp/requirements-runtime.txt
COPY patches/patroni /tmp/patroni-patches
COPY patroni-drivers /tmp/patroni-drivers
# Patches to the pinned Patroni apply exactly or fail the build.
RUN python3 -m venv /opt/patroni \
    && /opt/patroni/bin/python -m pip install --no-cache-dir --upgrade pip==26.2.0 \
    && /opt/patroni/bin/python -m pip install --no-cache-dir --require-hashes -r /tmp/requirements-runtime.txt \
    && /opt/patroni/bin/python -m pip check \
    && site=$(/opt/patroni/bin/python -c 'import sysconfig; print(sysconfig.get_paths()["purelib"])') \
    && cd "$site" && git apply --include="patroni/*" /tmp/patroni-patches/*.patch \
    && cp /tmp/patroni-drivers/*.py "$site/" \
    && /opt/patroni/bin/python -m compileall -q "$site/patroni" "$site/flux_fence.py" \
    && /opt/patroni/bin/python -m pip uninstall -y pip setuptools wheel

FROM ubuntu:24.04

# Every PostgreSQL major a deployment may hold is installed side by side: existing
# data runs on its own major, and pg_upgrade needs the old and new binaries
# together. A new cluster is created at the spec's POSTGRES_MAJOR, or at
# DEFAULT_POSTGRES_MAJOR, and never below OLDEST_NEW_CLUSTER_MAJOR (14 is past
# end of life and is carried only to run existing data and upgrade it).
ARG POSTGRES_MAJORS="14 15 16 17 18 19"
ARG OLDEST_NEW_CLUSTER_MAJOR=15
ARG DEFAULT_POSTGRES_MAJOR=18
ARG VERSION=dev
ARG TARGETARCH

SHELL ["/bin/bash", "-o", "pipefail", "-c"]

ENV DEBIAN_FRONTEND=noninteractive
ENV DEFAULT_POSTGRES_MAJOR=${DEFAULT_POSTGRES_MAJOR}
ENV OLDEST_NEW_CLUSTER_MAJOR=${OLDEST_NEW_CLUSTER_MAJOR}
ENV PATH="/opt/patroni/bin:${PATH}"

LABEL org.opencontainers.image.version="${VERSION}" \
      runonflux.postgres.majors="${POSTGRES_MAJORS}" \
      runonflux.postgres.default-major="${DEFAULT_POSTGRES_MAJOR}"

# The Ubuntu archive mirror the build installs from.
ARG UBUNTU_MIRROR=http://archive.ubuntu.com/ubuntu/

# PGDG's archive signing key, checked by fingerprint before it is trusted.
ARG PGDG_KEY_FINGERPRINT=B97B0AFCAA1A47F044F244A07FCC7D46ACCC4CF8

# System dependencies and every PostgreSQL major from PGDG. The apt cache mounts
# keep downloaded packages between builds; they are not part of the image.
RUN --mount=type=cache,target=/var/cache/apt,sharing=locked \
    --mount=type=cache,target=/var/lib/apt/lists,sharing=locked \
    sed -i "s#http://archive.ubuntu.com/ubuntu/#${UBUNTU_MIRROR}#" /etc/apt/sources.list.d/ubuntu.sources \
    && rm -f /etc/apt/apt.conf.d/docker-clean \
    && echo 'Binary::apt::APT::Keep-Downloaded-Packages "true";' > /etc/apt/apt.conf.d/keep-cache \
    && apt-get update && apt-get upgrade -y \
    && apt-get install -y --no-install-recommends \
    curl \
    jq \
    python3 \
    supervisor \
    sudo \
    wget \
    gnupg \
    ca-certificates \
    lsb-release \
    net-tools \
    procps \
    openssl \
    xxd \
    vim-common \
    gnutls-bin \
    && curl -fsSL --retry 3 --retry-all-errors --connect-timeout 10 --max-time 60 \
        https://www.postgresql.org/media/keys/ACCC4CF8.asc -o /tmp/postgresql-key.asc \
    && test "$(gpg --batch --with-colons --show-keys /tmp/postgresql-key.asc | awk -F: '$1 == "fpr" {print $10; exit}')" = "$PGDG_KEY_FINGERPRINT" \
    && gpg --batch --dearmor -o /usr/share/keyrings/postgresql-keyring.gpg /tmp/postgresql-key.asc \
    && rm /tmp/postgresql-key.asc \
    && echo "deb [signed-by=/usr/share/keyrings/postgresql-keyring.gpg] https://apt.postgresql.org/pub/repos/apt $(lsb_release -cs)-pgdg main" \
        > /etc/apt/sources.list.d/pgdg.list \
    && apt-get update \
    && apt-get install -y --no-install-recommends \
        $(for major in ${POSTGRES_MAJORS}; do printf 'postgresql-%s postgresql-client-%s postgresql-%s-pgvector ' "$major" "$major" "$major"; done)

COPY --from=pythonbuild /opt/patroni /opt/patroni

# Create necessary directories
RUN mkdir -p /etc/patroni /app /var/log/supervisor /var/lib/postgresql/data /var/lib/postgresql/backups /etc/ssl/cluster/{ca,etcd,postgres,patroni}

# Create postgres user and set permissions
RUN chown -R postgres:postgres /var/lib/postgresql
RUN chmod 700 /var/lib/postgresql/data

# Copy configuration templates and scripts
# Legacy scripts retained for: certs generation (called from Go), diagnostics.
COPY patroni.yml.tpl /app/patroni.yml.tpl
COPY supervisord.conf /etc/supervisor/conf.d/supervisord.conf
COPY post_bootstrap.sh /app/post_bootstrap.sh
COPY diagnose.sh /app/diagnose.sh
COPY generate-certs.sh /app/generate-certs.sh
COPY VERSION /app/VERSION

# etcd from the upstream release, checked against the release's SHA256SUMS.
ARG ETCD_VERSION=3.6.18
ARG ETCD_SHA256_AMD64=3482439e0971c6f538b477356fc86825c3a792d2a8d5e67b15550b552e35f3cb
ARG ETCD_SHA256_ARM64=99804bec39d07ab315e28e37c0428d6da995908d81b8a21a5cfd91b2f3a5c577
RUN arch="${TARGETARCH:-amd64}" \
    && case "$arch" in amd64) sum="$ETCD_SHA256_AMD64" ;; arm64) sum="$ETCD_SHA256_ARM64" ;; *) echo "no etcd for $arch" >&2; exit 1 ;; esac \
    && curl -fsSL --retry 3 --retry-all-errors --connect-timeout 10 --max-time 120 \
        "https://github.com/etcd-io/etcd/releases/download/v${ETCD_VERSION}/etcd-v${ETCD_VERSION}-linux-${arch}.tar.gz" -o /tmp/etcd.tar.gz \
    && echo "${sum}  /tmp/etcd.tar.gz" | sha256sum -c - \
    && tar -xzf /tmp/etcd.tar.gz -C /usr/local/bin --strip-components=1 \
        "etcd-v${ETCD_VERSION}-linux-${arch}/etcd" "etcd-v${ETCD_VERSION}-linux-${arch}/etcdctl" "etcd-v${ETCD_VERSION}-linux-${arch}/etcdutl" \
    && rm /tmp/etcd.tar.gz \
    && etcd --version

# Copy Go binary
COPY --from=gobuild /out/flux-agent /app/flux-agent

# Make scripts executable
RUN chmod +x /app/diagnose.sh /app/generate-certs.sh /app/post_bootstrap.sh /app/flux-agent

# Set working directory
WORKDIR /app

# Expose ports
# 5432 = postgres direct, 8008 = patroni REST, 2379/2380 = etcd, 5433 = primary-routing proxy
EXPOSE 5432 5433 8008 2379 2380

# Healthy once this member's etcd is a healthy voter and Patroni reports it
# ready (a running leader, or a replica streaming within its lag limit). FluxOS
# waits for healthy before the next member of the app goes down. A replica that
# clones a large database stays "starting" until the clone finishes.
HEALTHCHECK --interval=10s --timeout=10s --start-period=10m --start-interval=2s --retries=3 \
    CMD ["/app/flux-agent", "healthcheck"]

# Runtime volumes are mounted after the image is built and may hide directories
# created above or replace them with root-owned mount points. Recreate the
# Supervisor log directory and make the configured backup directory writable by
# the postgres user before init or Supervisor starts.
CMD ["/bin/bash", "-c", "mkdir -p /var/log/supervisor && install -d -o postgres -g postgres -m 0700 \"${BACKUP_DIR:-/var/lib/postgresql/backups}\" && /app/flux-agent init && exec /app/flux-agent supervise"]
