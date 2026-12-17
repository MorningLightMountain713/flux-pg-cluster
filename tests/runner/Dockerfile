# The cluster test runner: Python with the test requirements, and the docker CLI
# and compose plugin to drive the cluster through the host's docker socket.
FROM docker:29.1-cli AS dockercli

FROM python:3.14-slim
COPY --from=dockercli /usr/local/bin/docker /usr/local/bin/docker
COPY --from=dockercli /usr/local/libexec/docker/cli-plugins/docker-compose /usr/local/libexec/docker/cli-plugins/docker-compose
COPY requirements-test.txt /tmp/requirements-test.txt
RUN pip install --no-cache-dir -r /tmp/requirements-test.txt
