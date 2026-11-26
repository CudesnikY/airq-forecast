FROM apache/airflow:3.4.0-python3.12
# pandas, pyarrow, sqlalchemy і psycopg2 для коду проєкту, у межах constraints Airflow
RUN pip install --no-cache-dir "apache-airflow==3.4.0" pandas pyarrow psycopg2-binary \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-3.12.txt"
