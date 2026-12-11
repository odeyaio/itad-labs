# ITAD Labs

Сквозной учебный data-проект курса «Информационные технологии анализа данных».

## Контур данных

```text
Источник → raw в SeaweedFS → staging → mart → анализ и отчёт.
```

SeaweedFS хранит файлы. Airflow ожидает и скачивает HTTP-источник. PostgreSQL используется только как база метаданных
Airflow. DuckDB читает и записывает Parquet-объекты в SeaweedFS, а dbt задаёт SQL-модели. dbt запускается через `uv`, а не
как отдельный Docker-сервис.

SeaweedFS работает в одном контейнере в режиме `weed mini`. При запуске entrypoint готовит права тома и
переключается на пользователя `seaweed`, а `S3_BUCKET=raw,staging,mart` обеспечивает создание недостающих бакетов.
Существующие объекты сохраняются. Healthcheck проверяет подписанным S3-запросом доступность каждого бакета.
Размер внутренних томов SeaweedFS задан равным 256 МиБ, чтобы на небольшом локальном диске хватало томов для
служебных данных и всех трёх бакетов. Это не ограничение общего размера бакета.

После успешной проверки airflow scheduler применяет миграции метабазы и создаёт администратора из `.env`, затем начинает
работу. Airflow webserver запускается после успешной проверки heartbeat scheduler. Отдельные init-сервисы не нужны.

Используются стандартные порты SeaweedFS: S3 API доступен на `http://localhost:8333`, а файловый интерфейс — по адресу
`http://localhost:8888/buckets/`; в нём видны бакеты и их объекты. На хосте используются `S3_ENDPOINT`,
`S3_ACCESS_KEY` и `S3_SECRET_KEY` из `.env`, а Airflow получает подключение `s3_conn` с адресом
`http://seaweedfs:8333` внутри сети Compose.

## Команды

Команды ниже работают одинаково в PowerShell, macOS и Linux. Для `dbt` предварительно скопируйте
`dbt/profiles.yml.example` в `dbt/profiles.yml`.

```bash
uv run ruff check .

docker compose up --build -d
# После успешного запуска ingest_raw с датой 2026-10-14 (см. ЛР № 8):
uv run --env-file .env python scripts/read_raw.py --path \
  "s3://raw/nyc311_manhattan/ingested_on=2026-10-14/nyc311_manhattan_2025-01.csv"
uv run --env-file .env dbt build --project-dir dbt --profiles-dir dbt
docker compose down
```

## Структура

- `config/` — будущие правила качества.
- `data/source/` — неизменяемые Git-снимки для ручного fallback.
- `airflow/dags/` — DAG'и оркестрации.
- `src/` — код ingestion, проверки и анализа.
- `scripts/` — кроссплатформенные точки входа для локальных проверок.
- `dbt/` — dbt-модели, материализуемые во внешние Parquet-файлы SeaweedFS.
- `infra/` — место для инфраструктурных материалов следующих лабораторных работ.

## Лабораторная работа № 2

Источник NYC 311, обращения в Манхэттене за январь 2025 года,
выгрузка содержит 8 полей для метрик и срезов из Project Brief

Project Brief сохранён в `docs/project_brief.md`, резервный снимок в `data/source/`

После запуска инфраструктуры DAG `ingest_raw` запускается через Airflow

В команде проверки чтения `<ds>` обозначает логическую дату запуска

```bash
uv run --env-file .env python scripts/read_raw.py --path \
  "s3://raw/nyc311_manhattan/ingested_on=<ds>/nyc311_manhattan_2025-01.csv"
```

Повторная проверка выполняется через очистку задач того же запуска в Airflow,
при этом существующий raw-объект остаётся неизменным

Результаты проверок и скриншоты находятся в [docs/evidence/](docs/evidence/)

## Лабораторная работа № 3

[Ноутбук](notebooks/profile_quality.ipynb) читает raw из ЛР № 2, строит профиль,
проверяет пять правил качества и записывает staging и карантин в SeaweedFS

Ноутбук выполняется сверху вниз с ядром Python из `.venv` на работающем стенде,
подключение загружается из локального `.env`

[Отчёт](docs/data_quality_report.md) содержит результаты, решения и проверку двух запусков

## Лабораторная работа № 4

[Ноутбук](notebooks/build_mart.ipynb) собирает из staging витрину `service_requests`
для сравнения числа обращений и времени до закрытия по типам проблем и агентствам

Parquet сохраняется в SeaweedFS в слое mart, ноутбук проверяет результат после чтения из S3

[Описание модели](docs/mart.md) содержит гранулярность, меры, происхождение полей и ограничения

## Лабораторная работа № 8

dbt повторяет подготовку, карантин, витрину и расчёт метрик из ЛР № 3–7.
DAG `build_nyc311_dbt` ожидает успешного завершения `ingest_raw` с той же
логической датой и запускает `dbt build`. См. [итоговый отчёт](docs/final_report.md)
и [команды dbt](dbt/README.md).

Для воспроизведения предыдущих работ на неизменяемом снимке создайте локальный
`.env` по примеру, добавьте `ITAD_USE_PINNED_SNAPSHOT=1` и поднимите чистый
стенд с отдельным именем Compose-проекта. Пример команд, если порты свободны:

```bash
docker compose -p itad-lab08 up --build -d
docker compose -p itad-lab08 exec airflow-scheduler airflow dags unpause ingest_raw
docker compose -p itad-lab08 exec airflow-scheduler airflow dags unpause build_nyc311_dbt
docker compose -p itad-lab08 exec airflow-scheduler airflow dags trigger \
  --run-id lab08_ingest --exec-date 2026-10-14T00:00:00Z ingest_raw
docker compose -p itad-lab08 exec airflow-scheduler airflow dags trigger \
  --run-id lab08_build --exec-date 2026-10-14T00:00:00Z build_nyc311_dbt
```

После первого успешного прогона пересоберите эталонную витрину и сохраните сверку:

```bash
uv run python scripts/build_local_mart.py
uv run --env-file .env python scripts/verify_lab08.py > /tmp/itad08-first.json
```

Очистите задачи обоих запусков, не меняя логическую дату. Убедитесь, что оба
DAG снова завершились, и сравните результаты:

```bash
uv run --env-file .env python scripts/verify_lab08.py > /tmp/itad08-second.json
diff -u /tmp/itad08-first.json /tmp/itad08-second.json
```

Сверка читает объекты из S3, сравнивает витрину с локальной пересборкой, а
четыре набора показателей с SQL из ноутбука. Пустой diff означает, что число
строк и SHA-256 файлов совпали в обоих прогонах.

В режиме закреплённого снимка загрузка сверяет SHA-256 с `manifest.json`,
не перезаписывает существующий исходник и отклоняет несовпадающий снимок.
Без настройки `ITAD_USE_PINNED_SNAPSHOT=1` загрузка работает через NYC Open Data;
ответ API в другой день не обязан совпадать с историческим снимком.
