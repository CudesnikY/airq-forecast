# Моніторинг (ЛР4): задача дрейфу (CronJob), приймач сповіщень і Job перенавчання.
#   docker build -f docker/monitor.Dockerfile -t airq/monitor:lab4 .
FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 \
    PYTHONPATH=/app/src PROMETHEUS_DISABLE_CREATED_SERIES=True MLFLOW_DISABLE_AGENT_HINT=1 \
    PYTHONWARNINGS=ignore::SyntaxWarning GIT_PYTHON_REFRESH=quiet
RUN pip install uv==0.11.32
WORKDIR /app
COPY pyproject.toml uv.lock ./
RUN uv export --frozen --only-group monitor --no-hashes --no-emit-project -o /tmp/req.txt \
 && uv pip install --system --no-cache -r /tmp/req.txt
COPY src/ src/
COPY configs/monitoring.yaml configs/
ARG GIT_COMMIT=unknown
ENV GIT_COMMIT=${GIT_COMMIT}
RUN useradd -m -u 10001 app
USER 10001
CMD ["python", "-m", "airq.monitoring.drift"]
