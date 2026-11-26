-- Один PostgreSQL, три бази: сховище даних, метадані Airflow, backend store MLflow.
CREATE USER airq WITH PASSWORD 'airq';
CREATE DATABASE airq OWNER airq;
CREATE USER airflow WITH PASSWORD 'airflow';
CREATE DATABASE airflow OWNER airflow;
CREATE USER mlflow WITH PASSWORD 'mlflow';
CREATE DATABASE mlflow OWNER mlflow;
-- ЛР3: векторний індекс у базі airq (розширення ставить суперкористувач)
\c airq
CREATE EXTENSION IF NOT EXISTS vector;
