# Root assignment image: local FastAPI inference service, no training.
FROM python:3.11.18-slim-bookworm
WORKDIR /app
RUN pip install --no-cache-dir uv==0.13.7
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --link-mode copy
COPY app ./app
COPY ml ./ml
COPY scripts/__init__.py scripts/validate_dataset.py ./scripts/
ENV PATH="/app/.venv/bin:${PATH}" PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
EXPOSE 8000
CMD ["python", "-m", "uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]
