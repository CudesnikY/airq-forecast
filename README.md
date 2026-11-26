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
cp .env.example .env        # облікові дані локальних S3 / PostgreSQL
make setup
make up                     # PostgreSQL :5432, S3 (SeaweedFS) :9000, MLflow :5000, Airflow :8080
```

Порти 5432, 5000, 8080, 9000 і 9001 мають бути вільні. Інтерфейс Airflow відкривається без логіна (`SIMPLE_AUTH_MANAGER_ALL_ADMINS`, лише для локального запуску).

### 2. Версіонування сирих даних

- Інструмент: DVC 3.67, каталог `data/raw` (12 CSV, 32,1 МБ, 420 768 рядків). Вибірку не робив, бо даних менше за 200 МБ.
- Тип remote: S3-сумісне об'єктне сховище (з ЛР3 це SeaweedFS замість MinIO, див. design.md §6.2), `s3://airq-dvc/store`, endpoint `http://localhost:9000` (конфігурація в [.dvc/config](.dvc/config), вона в git). Ключі беруться з `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` у `.env`, у репозиторії їх немає.
- Поточна версія даних: `7aea6b3c1e14110bb65ad9cdf1e518ba.dir` ([data/raw.dvc](data/raw.dvc)).

Як отримати дані на чистому клоні:

```sh
make data-seed   # ТІЛЬКИ перший раз, на вашому свіжому порожньому S3: качає файли з публічного дзеркала,
                 # звіряє кожен з data/raw.md5 і робить push у remote
make data        # = uv run dvc pull data/raw   ← команда отримання даних
```

`make data-seed` потрібен тому, що remote це локальне S3-сховище: після `make up` у вас він порожній. Якщо хоч один файл відрізняється від записаної версії, push не відбудеться, тож потім `dvc pull` дає саме ту версію, що в `data/raw.dvc`.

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

Сервер MLflow 3.18 (`make up`, http://localhost:5000): backend store PostgreSQL (база `mlflow`), сховище артефактів S3 (`s3://mlflow/artifacts`, через проксі сервера).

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

## ЛР3: LLM-компонент (RAG над нормативами)

Задача LLM: відповідати черговому аналітику на питання по нормативах якості повітря (яка норма для добового PM2.5, з якого рівня тривога, хто входить у чутливі групи) з посиланнями на фрагменти документів. Детально: [design.md §5.1, §5.2](docs/design.md#51-постановка-задачі).

### Як запустити

Потрібна відеокарта NVIDIA з 16 ГБ (у мене RTX 5070 Ti) і Docker з підтримкою GPU. Усе разом на Windows: `powershell -ExecutionPolicy Bypass -File scripts\lab3_run.ps1`. Покроково:

```sh
make setup-rag                 # залежності RAG: pypdf, openai, sentence-transformers
make up && make rag-db         # стек + розширення pgvector
make corpus-seed SRC=~/Downloads   # тільки для порожнього S3: PDF з теки або з сайтів, звірка sha256
make corpus                    # = dvc pull corpus/raw
make llm-up                    # vLLM: Qwen2.5-7B-Instruct-AWQ, OpenAI-сумісний API на :8000
make ingest                    # корпус -> фрагменти -> ембединги -> pgvector
make rag-ablation              # top_k = 0, 1, 3, 5: пошук + відповіді + reports/lab3/ablation.md
```

### Корпус

Три публічні документи англійською, 402 сторінки ([corpus/manifest.yaml](corpus/manifest.yaml): джерела, ліцензії, sha256):

| id | Документ | Сторінок |
|---|---|---|
| `who_aqg_2021` | WHO global air quality guidelines (2021) | 300 |
| `eu_directive_2024_2881` | Директива (ЄС) 2024/2881 про якість атмосферного повітря | 70 |
| `epa_aqi_tad_2026` | US EPA, Technical Assistance Document for the Reporting of Daily Air Quality – the AQI (травень 2026) | 32 |

PDF лежать у `corpus/raw` під DVC (`corpus/raw.dvc`, версія `09145497f6cc9cba7c3d168a20c4f083.dir`) у тому ж S3-remote, що й дані ЛР2.

`make ingest` друкує кількість документів. Результат:

```
документів: 3
фрагментів: 1062 {'who_aqg_2021': 756, 'eu_directive_2024_2881': 252, 'epa_aqi_tad_2026': 54}
```

### Конвеєр

- Параметри задані один раз у [configs/rag.yaml](configs/rag.yaml): розмір фрагмента 1000 символів з перекриттям 150, модель ембедингів `sentence-transformers/all-MiniLM-L6-v2` (CPU, 384 виміри), top-k = 5. Цей файл читають і індексація, і запит, і оцінка.
- Індекс: таблиця `rag.chunks` у PostgreSQL з pgvector, у кожному рядку `index_version` (хеш корпусу, нарізки і моделі). Якщо параметри в конфігу змінились, а індекс ні, запит зупиняється з повідомленням «виконайте make ingest».
- Промпти лежать файлами: [prompts/answer_rag.md](prompts/answer_rag.md) (з фрагментами), [prompts/answer_closed_book.md](prompts/answer_closed_book.md) (LLM без пошуку), [prompts/judge.md](prompts/judge.md) (суддя). У кожен запуск MLflow пишуться шлях і sha256 промпту, а сам файл зберігається як артефакт; змінений промпт дає новий хеш і новий запуск.
- LLM: vLLM 0.34 у docker compose (профіль `llm`), Qwen2.5-7B-Instruct-AWQ (7B, 4-бітна AWQ), temperature 0, max_tokens 300. Код звертається до нього через OpenAI-сумісний API, як до звичайного API.

### Оцінка

Набір [data/eval/questions.yaml](data/eval/questions.yaml): 30 питань (15 до WHO, 9 до директиви ЄС, 6 до EPA), для кожного документ і сторінки з відповіддю, еталонна відповідь і ключові факти. Питання сформульовано за властивостями, без назв документів і речовин там, де це можливо (наприклад, «the odourless gas from incomplete combustion» замість «carbon monoxide»), щоб пошук не знаходив відповідь простим збігом рядків. Чернетку питань склав Claude за текстом документів; я їх прочитав і перевірив сторінки та відповіді.

- Пошук: hit rate@k і MRR@k рахує [src/airq/rag/metrics.py](src/airq/rag/metrics.py); фрагмент релевантний, якщо він з потрібного документа і перетинає потрібні сторінки.
- Відповіді: LLM-суддя з версіонованим промптом ставить 0, 1 або 2 бали, метрика = середнє / 2. Додатково детермінована частка ключових фактів у відповіді.
- Усе логується в MLflow, експеримент `airq-rag`: модель, temperature, max_tokens, top-k, хеші промптів, `index_version`, версія корпусу, git commit, метрики, токени, затримки; відповіді зберігаються як артефакт `answers.jsonl` (копії в [reports/lab3](reports/lab3)).

### Результати: змінюємо top-k

k = 0 це та сама LLM без пошуку, тобто LLM-baseline.

| top-k | Hit rate@k | MRR@k | Оцінка відповідей (суддя) | Частка ключових фактів | p50, с | p95, с | Вхідних токенів / запит | Вихідних токенів / запит |
|---|---|---|---|---|---|---|---|---|
| 0 (без пошуку) | — | — | 0,250 | 0,200 | 0,31 | 0,66 | 132 | 36 |
| 1 | 0,233 | 0,233 | 0,217 | 0,194 | 0,12 | 0,61 | 428 | 23 |
| 3 | 0,400 | 0,311 | 0,383 | 0,389 | 0,27 | 0,75 | 983 | 29 |
| **5** | **0,533** | **0,343** | **0,400** | **0,417** | 0,32 | 0,67 | 1 493 | 31 |

З пошуком (k = 5) відповіді помітно кращі, ніж без нього (0,40 проти 0,25), але абсолютний рівень низький, бо пошук знаходить потрібний фрагмент лише для 16 з 30 питань. Розбір промахів і наступні кроки: [design.md §7.2](docs/design.md#72-результати-експериментів).

### Вартість і затримка

Кожен запуск з відповідями логує токени (як їх рахує сервер), час GPU і p50 / p95 затримки по 30 викликах; перший виклик у прогоні без пошуку був першим після старту сервера, тобто холодним (0,31 с). Інференс локальний, тож `cost_usd = 0`; ресурс: RTX 5070 Ti 16 ГБ, vLLM зайняв 15 357 МіБ ([reports/lab3/gpu.txt](reports/lab3/gpu.txt)), 0,34 с GPU на відповідь при k = 5. Ті самі токени через API gpt-4.1-mini коштували б близько $0,0008 за запит з оцінкою. Чому обрано локальний інференс: [design.md §6.3, §6.7, §7.1](docs/design.md#63-продуктивність).

## ЛР4: розгортання в Minikube і моніторинг

Обидва сервіси, сервер MLflow і моніторинг працюють у Minikube; PostgreSQL (з pgvector), S3 і vLLM лишились у docker compose на тому самому комп'ютері (vLLM потрібна GPU, а стан не хочеться тримати в томі Minikube). Топологія і пояснення: [design.md §6.1](docs/design.md#61-загальна-архітектура).

![Топологія кластера](docs/diagrams/cluster.png)

### Що потрібно

- Docker Desktop, контейнерам доступно щонайменше 8 ГБ пам'яті (Minikube бере 6 ГБ; vLLM окремо займає GPU і кілька ГБ RAM). Якщо пам'яті мало: `-Memory 4g` або `-NoLLM`.
- Minikube і kubectl: `winget install Kubernetes.minikube` і `winget install Kubernetes.kubectl`.
- uv, git. Для LLM-сервісу: GPU NVIDIA з 16 ГБ і готовий індекс з ЛР3 (без них використовуйте `-NoLLM`).
- Telegram для сповіщень (необов'язково, без нього сповіщення видно лише в Alertmanager): створіть бота в @BotFather, напишіть йому будь-що, відкрийте `https://api.telegram.org/bot<ТОКЕН>/getUpdates` і візьміть `chat.id`. Токен і id впишіть у свій `.env` (`TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID`). `.env` у git не потрапляє; у кластер ці значення йдуть лише через Secret.

### Одна команда

```powershell
powershell -ExecutionPolicy Bypass -File scripts\lab4_up.ps1          # Windows
pwsh scripts/lab4_up.ps1 -NoLLM                                      # без GPU; або make lab4-up
```

Скрипт ([scripts/lab4_up.ps1](scripts/lab4_up.ps1)) з чистого клону: створює `.env` з `.env.example`, ставить середовище з `uv.lock`, піднімає PostgreSQL і S3 (і vLLM), запускає Minikube, збирає чотири образи з репозиторію, створює Secret з `.env`, виконує `kubectl apply -k .`, перевіряє, що в реєстрі є `champion` з еталонною вибіркою (якщо ні, тягне дані через DVC і навчає модель), чекає готовності всіх подів і робить smoke-запит до `/predict` (і `/ask`). Лог з часом кожного кроку: `reports/lab4/lab4_up.log`.

Скільки триває. Повторний запуск, коли образи вже в Minikube, а модель у реєстрі (`-SkipBuild`), на моєму комп'ютері (Windows 11, Docker Desktop, RTX 5070 Ti) виміряно: **2 хв 23 с** ([reports/lab4/lab4_up.log](reports/lab4/lab4_up.log)). Найдовші кроки: навчання моделі з еталонною вибіркою (33 с) і очікування готовності подів (91 с). Перший запуск з чистого клону додає збирання чотирьох образів і їх копіювання у вузол Minikube (найдовше `llm-api` з PyTorch, понад 1 ГБ) і, якщо ваги vLLM ще не завантажені, саме завантаження (~5,5 ГБ). Цей час залежить від мережі; окремим заміром на чистій машині я його не фіксував.

Що довелося виправити на першому справжньому прогоні: образи, зібрані через `minikube docker-env`, лишались у Docker Desktop (buildx) і поди падали з `ErrImageNeverPull`, тому скрипт тепер робить `docker build` і `minikube image load`; MLflow 3 з кількома воркерами вилітав за ліміт пам'яті (`OOMKilled`), тому `--workers=1`, ліміт 2 ГіБ і `startupProbe`. Два невдалі запуски `drift-monitor` у списку Job нижче припадають саме на ці перші хвилини.

### Образи

Чотири образи збираються з кореня репозиторію звичайним `docker build`, а потім копіюються у вузол Minikube (`minikube image load`), тож реєстр не потрібен (`imagePullPolicy: Never`):

```sh
docker build -t airq/ml-api:lab4  -f docker/ml.Dockerfile .
docker build -t airq/llm-api:lab4 -f docker/llm.Dockerfile .
docker build -t airq/monitor:lab4 -f docker/monitor.Dockerfile .
docker build -t airq/mlflow:lab4  -f infra/mlflow.Dockerfile .
minikube -p airq image load airq/ml-api:lab4     # і так для кожного образу (make images)
```

Кожен образ ставить лише свою групу залежностей з `uv.lock` (`uv export --only-group serve-ml | serve-llm | monitor`), тож версії бібліотек ті самі, що при навчанні. В LLM-образ ставиться CPU-збірка PyTorch тієї самої версії і запікається модель ембедингів з `configs/rag.yaml`; LLM у кластер не потрапляє, сервіс звертається до vLLM по HTTP.

| Сервіс | Ендпоінти | Готовність (`/health`) |
|---|---|---|
| `ml-api` ([src/airq/serving/ml_app.py](src/airq/serving/ml_app.py)) | `POST /predict`, `POST /feedback`, `GET /version`, `/metrics`, `/livez` | 503, поки модель не завантажена з реєстру; liveness дивиться на `/livez`, тому под без моделі не отримує трафік, але й не перезапускається по колу |
| `llm-api` ([src/airq/serving/llm_app.py](src/airq/serving/llm_app.py)) | `POST /ask`, `GET /version`, `/metrics`, `/livez` | 503, поки не завантажено модель ембедингів, індекс не збігається з конфігом (`index_version`) або vLLM не відповідає |

Конфігурація: `configs/rag.yaml` і `prompts/` (ті самі файли, що в ЛР3), `configs/monitoring.yaml` і адреси сервісів ідуть у ConfigMap через `configMapGenerator` у [kustomization.yaml](kustomization.yaml); паролі, ключі S3 і токен Telegram у Secret, який скрипт збирає з `.env`. Readiness і liveness проби на обох сервісах: [k8s/ml-api.yaml](k8s/ml-api.yaml), [k8s/llm-api.yaml](k8s/llm-api.yaml).

### Стан кластера

```
kubectl -n airq get pods,svc   # після lab4_demo.ps1, 26.11.2026

NAME                                READY   STATUS      RESTARTS   AGE
pod/alert-hook-6dbbbbf78f-jljrk     1/1     Running     0          19m
pod/alertmanager-77fd5fd7f4-5w5xl   1/1     Running     0          26m
pod/drift-monitor-29928500-cpflj    0/1     Completed   0          15m
pod/drift-monitor-29928505-dqw75    0/1     Completed   0          10m
pod/drift-monitor-29928510-crkwz    0/1     Completed   0          5m58s
pod/drift-monitor-29928515-7hw7k    0/1     Completed   0          58s
pod/grafana-9694fb9df-6bpb6         1/1     Running     0          26m
pod/llm-api-65849f88f5-422fv        1/1     Running     0          19m
pod/ml-api-776bb99cf7-9sb8w         1/1     Running     0          8m52s
pod/mlflow-65596575cb-mb6zv         1/1     Running     0          17m
pod/prometheus-6859c7489b-47grx     1/1     Running     0          26m
pod/pushgateway-5696c77956-n5f77    1/1     Running     0          26m
pod/retrain-da10653285-vj8pq        0/1     Completed   0          18s

NAME                   TYPE        CLUSTER-IP       EXTERNAL-IP   PORT(S)
service/alert-hook     ClusterIP   10.102.118.250   <none>        8080/TCP
service/alertmanager   ClusterIP   10.100.150.205   <none>        9093/TCP
service/grafana        ClusterIP   10.107.194.3     <none>        3000/TCP
service/llm-api        ClusterIP   10.97.17.219     <none>        8080/TCP
service/ml-api         ClusterIP   10.96.184.151    <none>        8080/TCP
service/mlflow         ClusterIP   10.104.221.136   <none>        5000/TCP
service/postgres       ClusterIP   10.96.114.53     <none>        5432/TCP
service/prometheus     ClusterIP   10.106.13.46     <none>        9090/TCP
service/pushgateway    ClusterIP   10.108.20.40     <none>        9091/TCP
service/s3             ClusterIP   10.100.73.220    <none>        9000/TCP
service/vllm           ClusterIP   10.98.30.19      <none>        8000/TCP
```

### Модель з реєстру за аліасом, просування без перезбирання

`ml-api` під час старту бере `models:/airq-pm25-next-day@champion` з MLflow у кластері (`http://mlflow:5000`, кластерний DNS); шляху до моделі в образі немає. Перевірка ([scripts/lab4_demo.ps1](scripts/lab4_demo.ps1) `-Part promote`): навчити нову версію з аліасом `challenger`, перенести на неї `champion` (`python -m airq.registry promote`), `kubectl rollout restart deploy/ml-api`, і `/version` показує нову версію при тому самому ідентифікаторі образу.

Результат ([reports/lab4/promotion.json](reports/lab4/promotion.json)):

| | Версія `champion` у `/version` | run id | Образ пода `ml-api` |
|---|---|---|---|
| До | v3 | `8a7b84afeebb4170a295811efeabd9c3` | `sha256:3af5f6db3b54…d679a398` |
| Після `promote` і `rollout restart` | **v4** | `6d1a51898c18443cbbee73f48bbb4311` | `sha256:3af5f6db3b54…d679a398` (той самий) |

Під після перезапуску сам знайшов, що `champion` тепер вказує на v4, і завантажив її з MLflow (`loaded_at` 16:27:12 UTC). У версії v4 записано тег `promoted_to_champion` з іменем і часом і `previous_champion = 3` для відкату.

### Моніторинг за розкладом

CronJob `drift-monitor` кожні 5 хвилин бере з журналу запитів останнє 5-хвилинне вікно і порівнює його з train моделі `champion` (артефакт `reference/train.csv.gz`, який тепер логується разом з моделлю): Evidently DataDriftPreset (KS для числових ознак, χ² для станції, частка колонок з дрейфом), нормована відстань Вассерштейна по кожній ознаці й по прогнозу, MAE моделі й baseline на запитах з фактом. Числа йдуть у Pushgateway, звіт Evidently в MLflow (експеримент `airq-monitoring`). Сервіси віддають `/metrics` (кількість запитів, затримка, помилки), Prometheus знаходить поди через Kubernetes API. Дашборд Grafana [k8s/monitoring/dashboards/airq.json](k8s/monitoring/dashboards/airq.json) підтягується автоматично. Метрики, пороги, розклад і канал: [design.md §6.6](docs/design.md#66-моніторинг-і-сповіщення).

### Внесений дрейф, поріг, сповіщення

[scripts/replay.py](scripts/replay.py) бере рядки з відкладеного року (validation + test, 2016-03-01..2017-02-27, модель їх не бачила) і шле в `/predict` ML-сервісу, а потім факт у `/feedback`; сервіс пише кожен запит у журнал, і саме його читає задача моніторингу. Спершу 300 рядків без змін (вікно 1), потім 300 рядків зі зсувом (вікно 2): **у 30 % рядків усі ознаки PM2.5 (`pm25_mean`, `pm25_max`, `pm25_lag1`, `pm25_mean_7d`) помножено на 2**, як при збої калібрування частини датчиків. Параметри в [configs/monitoring.yaml](configs/monitoring.yaml), фактична кількість уражених рядків у `reports/lab4/replay_shift.json`.

Поріг: сповіщення `AirqInputDrift`, коли нормована відстань Вассерштейна для `pm25_mean` у вікні перевищує 0,15. Перед вибором я перевірив, що робить зсув з метриками на 500 симульованих вікнах ([reports/lab4/threshold.md](reports/lab4/threshold.md)): при 0,15 хибна тривога на вікнах без зсуву 4 %, а зсув ×2 у 30 % рядків виявляється в 97 % вікон. Стандартна частка колонок з дрейфом 0,5 не годиться: через справжню зміну SO2 і вітру між роками вона спрацьовує в 36 % вікон без жодного зсуву. Повне обґрунтування (частота хибних тривог, ціна пропуску, чого цей поріг не ловить): [design.md §6.6](docs/design.md#66-моніторинг-і-сповіщення).

![поріг](reports/lab4/threshold.png)

Результат на кластері 26.11.2026 (логи задачі: [вікно 1](reports/lab4/drift_window1.log), [вікно 2](reports/lab4/drift_window2.log)):

| Вікно (UTC) | Запитів / з фактом | W1/σ `pm25_mean` (поріг 0,15) | Частка колонок з дрейфом (KS) | MAE моделі | MAE baseline | Сповіщення |
|---|---|---|---|---|---|---|
| 1: 16:25–16:30, без змін | 301 / 300 | 0,059 | 0,33 | 34,5 | 46,0 | немає |
| 2: 16:30–16:35, ×2 у 104 з 300 рядків | 300 / 300 | **0,250** | 0,53 | 36,7 | 54,1 | `AirqInputDrift` о 16:35:25 |

Від кінця вікна (16:35:02) до повідомлення в Telegram минуло 23 с: задача відпрацювала за 9 с і відправила числа в Pushgateway, далі scrape Prometheus, оцінка правила і `group_wait` Alertmanager. Затримка `/predict` під час програвання: p50 14 мс, p95 16,5 мс.

Дашборд Grafana після двох вікон: крок дрейфу `pm25_mean` вище порогу, два сплески запитів, частка колонок з дрейфом, MAE, перехід версії моделі v3 → v4.

![Grafana](docs/img/lab4_grafana.png)

Сповіщення, як воно прийшло в Telegram:

![Telegram](docs/img/lab4_telegram.png)

### Stretch: перенавчання за сповіщенням

Alertmanager шле `AirqInputDrift` не лише в Telegram, а й webhook-ом в `alert-hook` ([src/airq/monitoring/alert_hook.py](src/airq/monitoring/alert_hook.py)). Той створює Kubernetes Job `retrain-…` ([src/airq/monitoring/retrain.py](src/airq/monitoring/retrain.py)): train поточного `champion` плюс запити вікна, що спрацювало, з фактом; кандидат порівнюється з `champion` на відкладеному test (без рядків, що потрапили у вікно) і реєструється з аліасом `challenger` і тегами `trigger=alert`, `promotion_rule=pass|fail`. `champion` не змінюється: просування затверджує людина (design.md §5.5). Повтор того самого сповіщення не створює другого Job: ім'я Job виводиться з відбитка сповіщення і часу його початку.

Спрацювання ([reports/lab4/alert_hook.log](reports/lab4/alert_hook.log), [reports/lab4/retrain.log](reports/lab4/retrain.log), [reports/lab4/retrain_job.yaml](reports/lab4/retrain_job.yaml)):

```
16:35:25  Prometheus: AirqInputDrift firing (pm25_mean 0.250 > 0.15)
16:35:40  alert-hook: сповіщення AirqInputDrift (2026-11-26T16:35:25.715Z): Job retrain-da10653285 -> created
16:35:46  retrain: champion v4; вікно #4 (16:30:02 .. 16:35:02): 300 рядків з фактом
16:35:46  retrain: test для порівняння: 2020 рядків (137 перетинались з вікном)
16:35:47  retrain: test MAE: champion 42.051, кандидат 40.764; правило 5.4 виконано
16:35:50  retrain: зареєстровано v5 з аліасом challenger; champion лишається v4
```

Job запущений сповіщенням, а не вручну: його створив `alert-hook` (мітка `trigger=alert`, анотації з відбитком і часом сповіщення). Кандидат формально проходить правило 5.4, але я б його не просував: у вікні третина рядків з навмисно зіпсованими PM2.5, а виграш на test (−3 %) походить радше з того, що в навчання потрапив свіжий рік. Саме тому рішення лишається за людиною.

## Таблиця зрілості (maturity scorecard)

| ЛР | Що | Стан | Підтвердження |
|---|---|---|---|
| 1 | Задача, метрики трьох рівнів (бізнес / модель / система) і вимоги | є | [design.md §1–4](docs/design.md#1-огляд) |
| 1 | Вибір даних обґрунтовано за списком (батчі, поділ за часом, затримка міток, корпус для LLM) | є | [design.md §5.2](docs/design.md#52-дані) |
| 1 | Діаграми контексту, потоку даних на семи шарах і розгортання, узгоджені з §6.2 | є | [design.md §6.1](docs/design.md#61-загальна-архітектура), [docs/diagrams](docs/diagrams) |
| 1 | Локальний стек зіставлено з хмарними сервісами, є оцінка вартості | є | [design.md §6.2, §6.7](docs/design.md#62-інфраструктура) |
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
| 3 | Проєктний документ: задача LLM, фактичний корпус, діаграма пошуку, виміряна вартість, вибір локального інференсу | є | [design.md §5.1, §5.2, §6.1, §6.3, §6.7, §7.1](docs/design.md#51-постановка-задачі), [діаграма](docs/diagrams/retrieval.png) |
| 3 | Корпус названо і версіоновано (що, скільки документів, звідки, публічний) | є | [corpus/manifest.yaml](corpus/manifest.yaml), [corpus/raw.dvc](corpus/raw.dvc) |
| 3 | LLM-baseline (без пошуку) як запуск у трекінгу з моделлю, параметрами, метрикою і хешем промпту | є | [src/airq/rag/evaluate.py](src/airq/rag/evaluate.py), запуск `llm-closed-book` в `airq-rag` |
| 3 | Промпти у файлах репозиторію, хеш у кожному запуску | є | [prompts/](prompts) |
| 3 | Відтворювана індексація: один конфіг для індексу й запиту, команда друкує кількість документів | є | [configs/rag.yaml](configs/rag.yaml), [src/airq/rag/ingest.py](src/airq/rag/ingest.py) |
| 3 | Векторний індекс у pgvector, локальні ембединги | є | [src/airq/rag/index.py](src/airq/rag/index.py), [docker-compose.yml](docker-compose.yml) |
| 3 | Набір для оцінки з релевантними сторінками й еталонами, перефразовані питання | є | [data/eval/questions.yaml](data/eval/questions.yaml) |
| 3 | Hit rate і MRR, метрика відповідей, таблиця за top-k | є | [README ЛР3](#результати-змінюємо-top-k), [reports/lab3/ablation.md](reports/lab3/ablation.md) |
| 3 | Токени, вартість, p50 / p95 затримки для кожного запуску, обґрунтування локального інференсу | є | [README ЛР3](#вартість-і-затримка), [design.md §6.7](docs/design.md#67-вартість) |
| 4 | Проєктний документ: хто отримує сповіщення і хто затверджує просування, реальна топологія кластера, виміряна продуктивність, метрики / пороги / розклад / канал моніторингу, сервіс інференсу, результати моніторингу | є | [design.md §5.5, §6.1, §6.2, §6.3, §6.6, §7.3](docs/design.md#55-участь-людини), [діаграма](docs/diagrams/cluster.png) |
| 4 | Образи ML- і LLM-сервісу збираються з репозиторію документованою командою; health-ендпоінт не готовий без моделі, є `/metrics` | є | [docker/](docker), [README ЛР4](#образи), [tests/test_lab4.py](tests/test_lab4.py) |
| 4 | LLM-сервіс тонкий, конфіг (модель, промпти, top-k) з того самого файлу, що в ЛР3 | є | [k8s/llm-api.yaml](k8s/llm-api.yaml), [kustomization.yaml](kustomization.yaml) |
| 4 | Deployment і Service на кожен сервіс, ConfigMap, Secret, readiness і liveness проби | є | [k8s/](k8s), [kustomization.yaml](kustomization.yaml) |
| 4 | Сервер трекінгу в кластері, доступний сервісу за кластерним DNS | є | [k8s/mlflow.yaml](k8s/mlflow.yaml) |
| 4 | Модель з реєстру за аліасом; просування нової версії і перезапуск без перезбирання образу | є | [README ЛР4](#модель-з-реєстру-за-аліасом-просування-без-перезбирання), `reports/lab4/promotion.json` |
| 4 | `kubectl get pods,svc`: обидва сервіси, MLflow і моніторинг готові | є | [README ЛР4](#стан-кластера) |
| 4 | Моніторинг за розкладом: reference проти поточного вікна, дрейф по ознаках, дрейф прогнозу, якість після надходження фактів | є | [k8s/monitoring/drift-cronjob.yaml](k8s/monitoring/drift-cronjob.yaml), [src/airq/monitoring/drift.py](src/airq/monitoring/drift.py) |
| 4 | Метрики сервісів і дрейфу в Prometheus (scrape + Pushgateway), дашборд Grafana з двома вікнами | є | [k8s/monitoring/](k8s/monitoring), [скріншот](#внесений-дрейф-поріг-сповіщення) |
| 4 | Внесений дрейф (перетворення і частка рядків задокументовані) через `/predict`, виявлений задачею | є | [scripts/replay.py](scripts/replay.py), [configs/monitoring.yaml](configs/monitoring.yaml), `reports/lab4/drift_window*.log` |
| 4 | Обґрунтований поріг: чому це значення, частота хибних тривог, ціна пропуску | є | [design.md §6.6](docs/design.md#66-моніторинг-і-сповіщення), [reports/lab4/threshold.md](reports/lab4/threshold.md) |
| 4 | Сповіщення доставлено людині (Telegram через Alertmanager) | є | [k8s/monitoring/alert-rules.yml](k8s/monitoring/alert-rules.yml), [скріншот](#внесений-дрейф-поріг-сповіщення) |
| 4 | Stretch: сповіщення саме запускає перенавчання кандидата | є | [README ЛР4](#stretch-перенавчання-за-сповіщенням), `reports/lab4/retrain.log` |
| 4 | Одна команда з чистого клону піднімає все і робить smoke-запит; час указано | є | [scripts/lab4_up.ps1](scripts/lab4_up.ps1), [README ЛР4](#одна-команда) |

Рядки складено за вимогами лабораторних. Appendix 3 (офіційного шаблону таблиці) в моїх матеріалах не було, тому формулювання варто звірити з ним.

## Дані та ліцензія

Beijing Multi-Site Air Quality: Zhang, S. et al. (2017), UCI Machine Learning Repository, DOI [10.24432/C5RK5G](https://doi.org/10.24432/C5RK5G), ліцензія CC BY 4.0. Дані використано без змін.
