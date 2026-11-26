# LLM-сервіс (ЛР4): пошук у pgvector + звернення до vLLM по HTTP. Сама LLM поза кластером.
#   docker build -f docker/llm.Dockerfile -t airq/llm-api:lab4 .
FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 \
    PYTHONPATH=/app/src PROMETHEUS_DISABLE_CREATED_SERIES=True HF_HOME=/opt/hf
RUN pip install uv==0.11.32
WORKDIR /app
COPY pyproject.toml uv.lock ./
# PyTorch з PyPI тягне CUDA (~3 ГБ). Ембединги рахуються на CPU, тому ставимо CPU-збірку тієї
# самої версії, що в uv.lock, а пакети CUDA з експорту прибираємо.
RUN uv export --frozen --only-group serve-llm --no-hashes --no-emit-project -o /tmp/req.txt \
 && TORCH=$(grep -E '^torch==' /tmp/req.txt | cut -d' ' -f1) \
 && grep -vE '^(torch|triton|nvidia-|cuda-)' /tmp/req.txt > /tmp/req-cpu.txt \
 && uv pip install --system --no-cache "$TORCH" --index-url https://download.pytorch.org/whl/cpu \
 && uv pip install --system --no-cache -r /tmp/req-cpu.txt
COPY src/ src/
# значення за замовчуванням; у кластері configs/rag.yaml і prompts/ монтуються з ConfigMap
COPY configs/ configs/
COPY prompts/ prompts/
COPY corpus/raw.dvc corpus/manifest.yaml corpus/
# модель ембедингів з конфігу запікається в образ, щоб старт пода не залежав від Hugging Face
RUN python -c "import yaml; from sentence_transformers import SentenceTransformer; \
SentenceTransformer(yaml.safe_load(open('configs/rag.yaml'))['embedding']['model'], device='cpu')" \
 && chmod -R a+rwX /opt/hf
ENV HF_HUB_OFFLINE=1
ARG GIT_COMMIT=unknown
ENV GIT_COMMIT=${GIT_COMMIT}
RUN useradd -m -u 10001 app
USER 10001
EXPOSE 8080
CMD ["uvicorn", "airq.serving.llm_app:app", "--host", "0.0.0.0", "--port", "8080"]
