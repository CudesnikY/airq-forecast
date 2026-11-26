# AirQ: прогноз PM2.5 на наступну добу

Курсовий проєкт з дисципліни «Проєктування систем машинного навчання». Бушний Андрій, група ЗК-51мн.

## Задача

Про дні з високим PM2.5 зазвичай дізнаються вже тоді, коли люди надихались брудним повітрям, бо тривогу піднімають ті самі датчики, що вимірюють забруднення.
Система щоночі, після надходження погодинних вимірювань за добу, прогнозує середньодобовий PM2.5 на завтра для кожної з 12 міських станцій моніторингу.
Кожен прогноз має позначку, якщо він перевищує добову норму 75 мкг/м³ (GB 3095-2012, клас II).
Черговий аналітик екологічної служби за цим прогнозом може за добу оголосити попередження або попросити обмежити викиди.
Дані: набір Beijing Multi-Site Air Quality (UCI, 2013–2017), який програється по одній добі, ніби це живий потік.

Проєктний документ: [docs/design.md](docs/design.md).

**Використані ШІ-інструменти:** Claude (Anthropic) для допомоги з текстом проєктного документа, діаграмами і налаштуванням репозиторію; рішення і числа перевіряв я.

## Запуск

Потрібно: Python 3.12+, [uv](https://docs.astral.sh/uv/), make, Docker (Compose v2).

```sh
make setup   # встановити зафіксоване середовище з uv.lock
make lint    # ruff check + ruff format --check (те саме в pre-commit і CI)
make test    # юніт-тести правил якості і відсутності витоку в ознаках
uv run pre-commit install   # за бажанням: лінтер на кожен коміт
```

## ЛР2: як відтворити кроки 2–6

Усе нижче запускається з кореня репозиторію на чистому клоні. Секрети лежать у `.env` (не потрапляє в git), Makefile його підвантажує.

```sh
cp .env.example .env        # облікові дані локальних MinIO / PostgreSQL
make setup
make up                     # PostgreSQL :5432, MinIO :9000 (консоль :9001), MLflow :5000, Airflow :8080
```

Порти 5432, 5000, 8080, 9000 і 9001 мають бути вільні. Інтерфейс Airflow відкривається без логіна (`SIMPLE_AUTH_MANAGER_ALL_ADMINS`, лише для локального запуску).

### 2. Версіонування сирих даних

- Інструмент: DVC 3.67, каталог `data/raw` (12 CSV, 32,1 МБ, 420 768 рядків). Вибірку не робив, бо даних менше за 200 МБ.
- Тип remote: S3-сумісне об'єктне сховище MinIO, `s3://airq-dvc/store`, endpoint `http://localhost:9000` (конфігурація в [.dvc/config](.dvc/config), вона в git). Ключі беруться з `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` у `.env`, у репозиторії їх немає.
- Поточна версія даних: `7aea6b3c1e14110bb65ad9cdf1e518ba.dir` ([data/raw.dvc](data/raw.dvc)).

Як отримати дані на чистому клоні:

```sh
make data-seed   # ТІЛЬКИ перший раз, на вашому свіжому порожньому MinIO: качає файли з публічного дзеркала,
                 # звіряє кожен з data/raw.md5 і робить push у remote
make data        # = uv run dvc pull data/raw   ← команда отримання даних
```

`make data-seed` потрібен тому, що remote це локальний MinIO: після `make up` у вас він порожній. Якщо хоч один файл відрізняється від записаної версії, push не відбудеться, тож потім `dvc pull` дає саме ту версію, що в `data/raw.dvc`.

Контрольні суми того, що прийшло:

```sh
uv run dvc status                   # "Data and pipelines are up to date."
(cd data && md5sum -c raw.md5)      # 12 × OK, MD5 кожного файлу, як їх записав DVC
cat data/raw/*.csv | sha256sum      # 1099e15923c9f1c93fc651c39b17dc8aba9a2abd616f99ba7f6768e8bf8e5454
```

### 3. ETL-пайплайн (Airflow 3.4)

DAG [`airq_daily_etl`](dags/airq_daily_etl.py): `extract → validate → transform → load → quality_check → build_features`. Код кроків: [src/airq/etl.py](src/airq/etl.py), [src/airq/features.py](src/airq/features.py).

Який варіант інтервалу я обрав. Розклад задано явно: `CronDataIntervalTimetable("@daily", timezone="UTC")`, тому запуски за розкладом і backfill мають справжній добовий `[data_interval_start, data_interval_end)`. Сам батч прив'язаний до logical date запуску: доба `D` = `[D 00:00, D+1 00:00)`. Для запусків за розкладом і backfill це те саме, що `data_interval_start`. Прив'язку до logical date я зробив тому, що в Airflow 3.4 при ручному запуску data interval береться від моменту запуску, а не від введеної дати. Мій перший ручний запуск для 2016-03-05 отримав інтервал 2026-11-21 … 2026-11-22. Час у джерелі місцевий і без часового поясу, тому межі порівнюються на тому самому годиннику.

Запуск одного інтервалу і перевірка, що завантажено тільки його:

```sh
make etl-backfill              # 2016-02-27 … 2016-03-04, історія для віконних ознак за 7 днів
make etl-run DATE=2016-03-05   # один запуск для logical date 2016-03-05
make etl-count DATE=2016-03-05 # 288 рядків = 12 станцій × 24 год, min 00:00, max 23:00
```

Ідемпотентне завантаження: delete-then-insert. `load` в одній транзакції видаляє `[start, end)` з `clean.hourly_measurements` і вставляє батч; первинний ключ `(station, ts)` дублікатів і так не пропустив би. Таблиця ознак завантажується так само по `(feature_date, feature_version)`. Той самий інтервал двічі: спочатку `make etl-run`, потім `make etl-rerun`, який робить clear того самого запуску (Airflow 3 не дає створити два запуски з однаковою logical date):

| | Лог задачі `load` | Рядків за 2016-03-05 у `clean.hourly_measurements` |
|---|---|---|
| Прогін 1 | `видалено 0, вставлено 288` | 288 |
| Прогін 2 (той самий інтервал) | `видалено 288, вставлено 288` | 288 |

Після кожного прогону `make etl-count` показує 12 станцій і межі `2016-03-05 00:00` … `2016-03-05 23:00`, тобто завантажено рівно цю добу.

Перевірка якості. `validate` перевіряє структуру: колонки, відомі станції, кількість рядків = 24 × 12. `quality_check` читає зі сховища те, що реально завантажилось за інтервал, і валить запуск, якщо рядків не 288, є дублікати `(station, ts)`, частка пропусків PM2.5 більша за 30 % або якесь значення виходить за фізичний діапазон ([src/airq/schema.py](src/airq/schema.py)). Якщо перевірка впала, `build_features` не запускається, тож погані дані не потрапляють у таблицю ознак.

Як я це тестував:

1. Юніт-тести ([tests/test_quality.py](tests/test_quality.py)): чиста синтетична доба проходить; пропущені рядки і видалена колонка валять `validate`; 50 % стертих PM2.5, тиск поза діапазоном і дубльований рядок дають проблему в `quality_check`.
2. Наскрізний тест: `make bad-data DATE=2016-03-06` робить пошкоджену копію архіву ([scripts/make_bad_data.py](scripts/make_bad_data.py): у цю добу стерто 60 % значень PM2.5, 24 значення PM10 = 5000) і запускає DAG на ній (параметр `raw_dir`). Схема і кількість рядків правильні, тому `validate` проходить, а `quality_check` падає з повідомленням
   `quality_check не пройдено: частка пропусків PM2.5 58.33% > 30%; 24 значень pm10 поза межами (0, 1000)`.
   Потім я видалив цей запуск і завантажив 2016-03-06 заново зі справжніх даних.

Задача, що впала, в інтерфейсі Airflow:

![quality_check впав](docs/img/airflow_quality_check_failed.png)

![граф запуску з упалим quality_check](docs/img/airflow_failed_run_graph.png)

Граф успішного запуску:

![граф успішного запуску](docs/img/airflow_success_graph.png)

### 4. Таблиця ознак і feature store

`build_features` заповнює `features.station_daily` (рядок на станцію і добу, колонка `feature_version = v1`). Звідки кожна ознака береться під час використання: [design.md §5.3](docs/design.md#53-методи).

Feast ([feature_repo/](feature_repo)): сутність `station`, feature view `station_daily` поверх `PostgreSQLSource` на таблиці ознак; offline store PostgreSQL, online store SQLite. Рядок за добу D має `event_timestamp = D+1 00:00`, тобто момент, коли доба закінчилась.

```sh
make feast-apply
make feast-pit
```

Point-in-time вибірка, коли мітка часу лежить між двома рядками ознак ([scripts/feast_pit_demo.py](scripts/feast_pit_demo.py)):

```
Рядки ознак в офлайн-таблиці:
station feature_date event_timestamp  pm25_mean  pm25_mean_7d  temp_mean
 Dongsi   2016-03-04      2016-03-05 313.916667    139.119048   6.079167
 Dongsi   2016-03-05      2016-03-06  59.333333    144.869048   8.916667

Feast get_historical_features на момент 2016-03-05 12:00:00+00:00:
station     event_timestamp  pm25_mean  pm25_mean_7d  temp_mean
 Dongsi 2016-03-05 12:00:00 313.916667    139.119048   6.079167

OK: повернуто рядок за 2016-03-04 (попередній), а не наступний.
```

Опівдні 5 березня доба ще не закінчилась, тому її середнє (59,3) невідоме, і Feast правильно повертає 4 березня (313,9). Наївне з'єднання «за останнім рядком» підставило б у навчання завтрашнє значення.

### 5. Baseline і модель на поділі без витоку

Поділ за часом ([design.md §5.4](docs/design.md#54-експерименти-і-валідація)): train 2013-03-01 … 2016-02-29, validation 2016-03-01 … 2016-08-31, test 2016-09-01 … 2017-02-27 (2 157 станціє-днів). Ціль: середнє PM2.5 наступної доби, мкг/м³.

| Test | MAE | RMSE | Recall перевищень (> 75) | Precision перевищень |
|---|---|---|---|---|
| Правило: персистентність, завтра = сьогодні | 55,47 | 79,97 | 0,651 | 0,651 |
| Модель: HistGradientBoostingRegressor | 41,90 | 64,45 | 0,760 | 0,734 |

Модель краща за правило на 24 % за MAE. Бізнес-цілі з design §3 (recall перевищень ≥ 0,80) вона поки не досягає.

### 6. Трекінг експериментів, реєстр, відтворення

Сервер MLflow 3.18 (`make up`, http://localhost:5000): backend store PostgreSQL (база `mlflow`), сховище артефактів MinIO (`s3://mlflow/artifacts`, через проксі сервера).

```sh
make train       # запуск baseline і запуск моделі в MLflow, реєстрація моделі
make reproduce   # відтворити модель @champion з її ідентифікаторів
```

Кожен запуск логує параметри (поділ, налаштування моделі, список ознак), метрики (MAE, RMSE, recall/precision перевищень для train/validation/test) і теги `data_version` (хеш DVC для `data/raw`) та `git_commit` (а також `git_dirty`, `feature_version`). Запуск моделі зареєстровано як `airq-pm25-next-day` версії 1 з тегами `data_version = 7aea6b3c1e14110bb65ad9cdf1e518ba.dir`, `git_commit = 43bf03ea3fe6a1b9bba11c795b1c797c8079141e` і аліасом `champion`. У ЛР4 модель завантажується як `models:/airq-pm25-next-day@champion`.

![версія моделі з тегами і аліасом](docs/img/mlflow_model_version.png)

`make reproduce` ([src/airq/reproduce.py](src/airq/reproduce.py)) бере обидва теги з `@champion`, розгортає цей коміт у тимчасовому git worktree, робить там `dvc pull` і перевіряє хеш даних, перенавчає модель без реєстрації (експеримент `airq-reproductions`) і порівнює test MAE з початковим. Допуск: |ΔMAE| ≤ 0,01 мкг/м³ (seed фіксований, тому очікується 0). Мій запуск:

```
airq-pm25-next-day@champion = v1, запуск 5d3f334de7fa48ab855e5fff21dab518
початковий test_mae 41.8959, відтворений 41.8959, |різниця| 0.000000
запуск відтворення d7f671466b5744fba69deeb18a715a23: OK, допуск 0.01
```

На вашій машині сервер MLflow спочатку порожній, тому спершу `make train` (він зареєструє версію 1 з вашого клону), а потім `make reproduce`.

## Таблиця зрілості (maturity scorecard)

| ЛР | Що | Стан | Підтвердження |
|---|---|---|---|
| 1 | Задача, метрики трьох рівнів (бізнес / модель / система) і вимоги | є | [design.md §1–4](docs/design.md#1-огляд) |
| 1 | Вибір даних обґрунтовано за списком (батчі, поділ за часом, затримка міток, корпус для LLM) | є | [design.md §5.2](docs/design.md#52-дані) |
| 1 | Діаграми контексту, потоку даних на семи шарах і розгортання, узгоджені з §6.2 | є | [design.md §6.1](docs/design.md#61-загальна-архітектура), [docs/diagrams](docs/diagrams) |
| 1 | Локальний стек зіставлено з хмарними сервісами, є оцінка вартості | є | [design.md §6.2, §6.6](docs/design.md#62-інфраструктура) |
| 1 | Зафіксоване середовище (pyproject + uv.lock) | є | [pyproject.toml](pyproject.toml), [uv.lock](uv.lock) |
| 1 | Лінтер у Makefile, pre-commit і CI на кожен push | є | [Makefile](Makefile), [.pre-commit-config.yaml](.pre-commit-config.yaml), [lint workflow](.github/workflows/lint.yml) |
| 2 | Проєктний документ оновлено: фактичні джерела, розмір батча, затримка міток, версія даних, реальні назви компонентів | є | [design.md §5.2–5.4, §6.1, §7.2](docs/design.md#52-дані), [діаграма потоку даних](docs/diagrams/dataflow.png) |
| 2 | Сирі дані під версіонуванням з remote; описано команду отримання і контрольну суму | є | [data/raw.dvc](data/raw.dvc), [.dvc/config](.dvc/config), [data/raw.md5](data/raw.md5), [README §2](#2-версіонування-сирих-даних) |
| 2 | Оркестрований ETL (extract, validate, transform, load, quality_check) по одному інтервалу | є | [dags/airq_daily_etl.py](dags/airq_daily_etl.py), [граф успішного запуску](docs/img/airflow_success_graph.png) |
| 2 | Ідемпотентне завантаження, показане двома прогонами одного інтервалу | є | [README §3](#3-etl-пайплайн-airflow-34): 288 / 288 рядків |
| 2 | Перевірка якості валить запуск на поганих даних, протестовано | є | [tests/test_quality.py](tests/test_quality.py), [задача, що впала](docs/img/airflow_quality_check_failed.png) |
| 2 | Таблиця ознак з `feature_version`; для кожної ознаки вказано джерело під час використання | є | [src/airq/features.py](src/airq/features.py), [design.md §5.3](docs/design.md#53-методи) |
| 2 | Feature store з point-in-time коректною вибіркою | є | [feature_repo/](feature_repo), [scripts/feast_pit_demo.py](scripts/feast_pit_demo.py) |
| 2 | Baseline-правило і навчена модель на поділі за часом, поруч | є | [README §5](#5-baseline-і-модель-на-поділі-без-витоку), [src/airq/train.py](src/airq/train.py) |
| 2 | Сервер трекінгу з базою даних і об'єктним сховищем артефактів | є | [docker-compose.yml](docker-compose.yml), [запуски](docs/img/mlflow_runs.png) |
| 2 | Модель зареєстрована з тегами версії даних і git commit та аліасом | є | [версія моделі](docs/img/mlflow_model_version.png) |
| 2 | Навчання відтворюється з ідентифікаторів у межах заданого допуску | є | [src/airq/reproduce.py](src/airq/reproduce.py), [README §6](#6-трекінг-експериментів-реєстр-відтворення) |

Рядки складено за вимогами лабораторних. Appendix 3 (офіційного шаблону таблиці) в моїх матеріалах не було, тому формулювання варто звірити з ним.

## Дані та ліцензія

Beijing Multi-Site Air Quality: Zhang, S. et al. (2017), UCI Machine Learning Repository, DOI [10.24432/C5RK5G](https://doi.org/10.24432/C5RK5G), ліцензія CC BY 4.0. Дані використано без змін.
