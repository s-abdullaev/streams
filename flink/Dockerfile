# Flink JobManager + TaskManager image with PyFlink installed.
# We start from the official Flink image (which already ships the
# JVM-side runtime) and add a Python venv that contains PyFlink.
FROM flink:1.18.1-scala_2.12-java11

# Install Python 3 and a few build deps. python3-distutils is needed
# by some legacy wheels; the rest let uv create a venv quickly.
USER root
RUN apt-get update -y && \
    apt-get install -y --no-install-recommends \
        python3 python3-dev python3-venv \
        ca-certificates && \
    rm -rf /var/lib/apt/lists/* && \
    ln -sf /usr/bin/python3 /usr/bin/python

# Pull the uv binary from Astral's official image and use it to
# create a managed venv that holds PyFlink.
COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /usr/local/bin/

ENV VIRTUAL_ENV=/opt/pyflink-venv \
    PATH="/opt/pyflink-venv/bin:${PATH}" \
    UV_LINK_MODE=copy

RUN uv venv $VIRTUAL_ENV --python python3 && \
    uv pip install --no-cache "apache-flink==1.18.1"

# Tell Flink which Python interpreter to use when it forks user-code
# Python processes (UDFs, lambdas in flat_map / map / filter, etc.).
ENV FLINK_PYTHON_EXECUTABLE=/opt/pyflink-venv/bin/python

# Restore the unprivileged user that the upstream image uses.
USER flink
