FROM python:3.11-slim

# Use uv even though there are no third-party deps - this keeps the
# project's Dockerfiles uniform and shows students the standard pattern.
COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /usr/local/bin/

WORKDIR /app

ENV VIRTUAL_ENV=/opt/venv \
    PATH="/opt/venv/bin:$PATH" \
    UV_LINK_MODE=copy
RUN uv venv $VIRTUAL_ENV

COPY socket_generator.py .

EXPOSE 9999
CMD ["python", "-u", "socket_generator.py"]
