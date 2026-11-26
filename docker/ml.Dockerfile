# ML-сервіс (ЛР4). Збирається з кореня репозиторію:
#   docker build -f docker/ml.Dockerfile -t airq/ml-api:lab4 .
# Модель в образ не потрапляє: под бере її з реєстру MLflow за аліасом під час старту.
FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 \
    PYTHONPATH=/app/src PROMETHEUS_DISABLE_CREATED_SERIES=True MLFLOW_DISABLE_AGENT_HINT=1
RUN pip install uv==0.11.32
WORKDIR /app
# лише залежності групи serve-ml з uv.lock, ті самі версії, що й при навчанні
COPY pyproject.toml uv.lock ./
RUN uv export --frozen --only-group serve-ml --no-hashes --no-emit-project -o /tmp/req.txt \
 && uv pip install --system --no-cache -r /tmp/req.txt
COPY src/ src/
ARG GIT_COMMIT=unknown
ENV GIT_COMMIT=${GIT_COMMIT}
RUN useradd -m -u 10001 app
USER 10001
EXPOSE 8080
CMD ["uvicorn", "airq.serving.ml_app:app", "--host", "0.0.0.0", "--port", "8080"]
