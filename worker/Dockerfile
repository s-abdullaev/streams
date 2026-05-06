FROM python:3.11-slim

# Pull the uv binary from Astral's official image (no install script).
COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /usr/local/bin/

WORKDIR /app

# Provision an isolated venv with uv. The container is already
# isolated, but using a venv keeps the install pattern consistent
# with the host workflow and avoids touching system site-packages.
ENV VIRTUAL_ENV=/opt/venv \
    PATH="/opt/venv/bin:$PATH" \
    UV_LINK_MODE=copy
RUN uv venv $VIRTUAL_ENV

COPY requirements.txt .
RUN uv pip install --no-cache -r requirements.txt

COPY tasks.py .

# Start the Celery worker. "-A tasks" points to tasks.py.
# "--loglevel=info" prints one line per task so the stream is visible.
CMD ["celery", "-A", "tasks", "worker", "--loglevel=info"]
