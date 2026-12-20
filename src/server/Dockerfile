FROM ghcr.io/astral-sh/uv:0.13.7-python3.13-trixie-slim

ENV UV_NO_DEV=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1
WORKDIR /app

COPY pyproject.toml uv.lock .python-version ./
RUN uv sync --locked
COPY src/server/ ./src/server/

RUN adduser -u 5678 --disabled-password --gecos "" app && chown -R app /app
USER app

EXPOSE 3001
CMD ["/app/.venv/bin/uvicorn", "main:app", "--app-dir", "src/server", "--host", "0.0.0.0", "--port", "3001"]
