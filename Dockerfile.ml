FROM python:3.11.18-slim-bookworm
RUN pip install --no-cache-dir uv==0.13.7
WORKDIR /opt/deps
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --group ml --link-mode copy
ENV PATH="/opt/deps/.venv/bin:${PATH}" \
    PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 \
    OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1 NUMEXPR_NUM_THREADS=1
WORKDIR /workspace
CMD ["python", "-m", "ml.train"]
