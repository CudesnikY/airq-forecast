-- Один PostgreSQL, три бази: сховище даних, метадані Airflow, backend store MLflow.
CREATE USER airq WITH PASSWORD 'airq';
CREATE DATABASE airq OWNER airq;
CREATE USER airflow WITH PASSWORD 'airflow';
CREATE DATABASE airflow OWNER airflow;
CREATE USER mlflow WITH PASSWORD 'mlflow';
CREATE DATABASE mlflow OWNER mlflow;
