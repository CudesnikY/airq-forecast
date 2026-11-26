# Підвантажуємо .env (скопіювати з .env.example) і передаємо змінні в усі команди.
-include .env
export

AIRFLOW ?= docker compose exec -T airflow airflow
DAG := airq_daily_etl
DATE ?= 2016-03-05
# шляхи так, як їх бачать воркери Airflow
AIRFLOW_DATA ?= /opt/airflow/project/data
PSQL ?= docker compose exec -T postgres psql -U airq -d airq

.PHONY: setup lint test up down data data-push data-seed etl-backfill etl-run etl-rerun etl-count \
        bad-data feast-apply feast-pit train reproduce setup-rag rag-db corpus corpus-seed llm-up \
        llm-check ingest rag-retrieval rag-baseline rag-answers rag-ablation gpu-info \
        lab4-up lab4-up-nollm lab4-demo lab4-ports images drift-now drift-threshold replay-baseline \
        replay-shift promote lab4-test

setup:  ## встановити зафіксоване середовище з uv.lock
	uv sync --frozen

lint:  ## лінтер (те саме в pre-commit і CI)
	uv run --frozen ruff check .
	uv run --frozen ruff format --check .

test:
	uv run --frozen pytest -q

# ---- ЛР2 -----------------------------------------------------------------
up:  ## PostgreSQL, MinIO, MLflow (:5000), Airflow (:8080)
	docker compose up -d --build

down:
	docker compose down

data:  ## забрати з remote на MinIO сирі дані версії з data/raw.dvc
	uv run --frozen dvc pull data/raw
	uv run --frozen dvc status

data-push:
	uv run --frozen dvc push

data-seed:  ## тільки для свіжого порожнього MinIO: завантажити, звірити суми, push
	uv run --frozen python scripts/seed_remote.py

etl-backfill:  ## тиждень перед DATE, щоб віконні ознаки мали історію
	$(AIRFLOW) dags unpause $(DAG)
	$(AIRFLOW) backfill create --dag-id $(DAG) --from-date 2016-02-27 --to-date 2016-03-04

etl-run:  ## один запуск для logical date DATE
	$(AIRFLOW) dags trigger $(DAG) --logical-date $(DATE)T00:00:00+00:00 --run-id manual_$(DATE)

etl-rerun:  ## повторно прогнати той самий інтервал (clear існуючого запуску)
	$(AIRFLOW) tasks clear $(DAG) -s $(DATE)T00:00:00+00:00 -e $(DATE)T00:00:00+00:00 -y

etl-count:  ## кількість рядків у сховищі за DATE
	$(PSQL) -c "SELECT count(*) AS rows, count(DISTINCT station) AS stations, min(ts), max(ts) \
	  FROM clean.hourly_measurements WHERE ts >= '$(DATE)' AND ts < date '$(DATE)' + 1;"

bad-data:  ## пошкоджена копія DATE=2016-03-06 і запуск, який має впасти на quality_check
	uv run --frozen python scripts/make_bad_data.py --day $(DATE) --out data/bad
	$(AIRFLOW) dags trigger $(DAG) --logical-date $(DATE)T00:00:00+00:00 --run-id bad_data_$(DATE) \
	  --conf '{"raw_dir": "$(AIRFLOW_DATA)/bad"}'

feast-apply:
	cd feature_repo && uv run --frozen feast apply

feast-pit:  ## перевірка point-in-time вибірки
	uv run --frozen python scripts/feast_pit_demo.py

train:  ## baseline + модель у MLflow, модель реєструється як @champion
	uv run --frozen python -m airq.train

reproduce:  ## відтворити модель @champion за її версією даних і git commit
	uv run --frozen python -m airq.reproduce --alias champion

# ---- ЛР3 -----------------------------------------------------------------
PSQL_ADMIN ?= docker compose exec -T postgres psql -U postgres -d airq
SRC ?= $(HOME)/Downloads

setup-rag:  ## середовище з залежностями RAG (pypdf, openai, sentence-transformers)
	uv sync --frozen --group rag

rag-db:  ## увімкнути pgvector у базі airq (для бази, створеної ще в ЛР2)
	$(PSQL_ADMIN) -c "CREATE EXTENSION IF NOT EXISTS vector;"

corpus:  ## отримати PDF корпусу з remote DVC
	uv run --frozen dvc pull corpus/raw

corpus-seed:  ## тільки для порожнього MinIO: взяти PDF з SRC або з сайтів, звірити sha256, push
	uv run --frozen --group rag python scripts/seed_corpus.py --from "$(SRC)"

llm-up:  ## vLLM на GPU, OpenAI-сумісний API на :8000
	docker compose --profile llm up -d vllm

llm-check:  ## чи відповідає LLM-сервер
	curl -s $(LLM_BASE_URL)/models

ingest:  ## корпус -> фрагменти -> ембединги -> pgvector; друкує кількість документів
	uv run --frozen --group rag python -m airq.rag.ingest

rag-retrieval:  ## hit rate і MRR для k = 1, 3, 5
	uv run --frozen --group rag python -m airq.rag.evaluate retrieval --k 1 3 5

rag-baseline:  ## LLM без пошуку (zero-shot baseline)
	uv run --frozen --group rag python -m airq.rag.evaluate answers --k 0

rag-answers:  ## RAG з top_k з конфігу
	uv run --frozen --group rag python -m airq.rag.evaluate answers

rag-ablation:  ## top_k = 0, 1, 3, 5: пошук + відповіді + таблиця reports/lab3/ablation.md
	uv run --frozen --group rag python -m airq.rag.evaluate ablation

gpu-info:  ## GPU і пам'ять, яку зайняв vLLM
	docker compose exec -T vllm nvidia-smi --query-gpu=name,memory.used,memory.total,power.draw \
	  --format=csv | tee reports/lab3/gpu.txt

# ---- ЛР4 -----------------------------------------------------------------
PWSH ?= pwsh
KC ?= kubectl -n airq
COMMIT := $(shell git rev-parse --short HEAD)

lab4-up:  ## усе однією командою: compose, Minikube, образи, kubectl apply -k ., smoke-запит
	$(PWSH) -File scripts/lab4_up.ps1

lab4-up-nollm:  ## те саме без GPU (llm-api масштабується в 0)
	$(PWSH) -File scripts/lab4_up.ps1 -NoLLM

lab4-demo:  ## просування версії + два вікна моніторингу + сповіщення + перенавчання
	$(PWSH) -File scripts/lab4_demo.ps1

lab4-ports:  ## Grafana :3000, Prometheus :9090, Alertmanager :9093, MLflow :5000, ml-api :8080
	$(PWSH) -File scripts/lab4_ports.ps1

images:  ## зібрати образи в Docker і завантажити у вузол Minikube (те саме робить lab4-up)
	docker build -t airq/mlflow:lab4 -f infra/mlflow.Dockerfile .
	docker build -t airq/ml-api:lab4 -f docker/ml.Dockerfile --build-arg GIT_COMMIT=$(COMMIT) .
	docker build -t airq/llm-api:lab4 -f docker/llm.Dockerfile --build-arg GIT_COMMIT=$(COMMIT) .
	docker build -t airq/monitor:lab4 -f docker/monitor.Dockerfile --build-arg GIT_COMMIT=$(COMMIT) .
	for i in mlflow ml-api llm-api monitor; do minikube -p airq image load airq/$$i:lab4; done

drift-now:  ## позаплановий запуск задачі дрейфу (для налагодження, не для демо stretch)
	$(KC) create job --from=cronjob/drift-monitor drift-manual-$$(date +%s)

drift-threshold:  ## симуляція вікон: частота хибних тривог і виявлення для кількох порогів
	uv run --frozen python scripts/drift_threshold.py

replay-baseline:  ## 300 відкладених рядків без змін у /predict (потрібен port-forward :8080)
	uv run --frozen python scripts/replay.py --mode baseline --align

replay-shift:  ## те саме зі зсувом з configs/monitoring.yaml
	uv run --frozen python scripts/replay.py --mode shift --align

promote:  ## challenger -> champion і перезапуск ml-api без перезбирання образу
	uv run --frozen python -m airq.registry promote --from challenger --to champion
	$(KC) rollout restart deploy/ml-api && $(KC) rollout status deploy/ml-api

lab4-test:  ## тести сервісів і моніторингу
	uv run --frozen --group serve-ml --group monitor pytest -q tests/test_lab4.py
