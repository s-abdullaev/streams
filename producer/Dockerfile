FROM python:3.11-slim

# Pull the uv binary from Astral's official image. uv is a fast,
# Rust-based replacement for pip + venv. We use it to provision an
# isolated virtual environment inside the container.
COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /usr/local/bin/

WORKDIR /app

# Create a virtual env at /opt/venv and put it first on PATH so all
# subsequent commands (uv pip install, uvicorn) implicitly use it.
ENV VIRTUAL_ENV=/opt/venv \
    PATH="/opt/venv/bin:$PATH" \
    UV_LINK_MODE=copy
RUN uv venv $VIRTUAL_ENV

COPY requirements.txt .
RUN uv pip install --no-cache -r requirements.txt

COPY app.py .

# uvicorn serves FastAPI on 0.0.0.0 so the container is reachable
# from the host (mapped to localhost:8000 in docker-compose.yml).
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000"]
