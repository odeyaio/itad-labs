# dbt и DuckDB

DuckDB выполняет SQL. dbt задаёт порядок сборки и проверок. Временные модели
`normalized_requests` и `checked_requests` существуют только во время запуска;
staging, карантин, витрина и показатели записываются как Parquet в SeaweedFS.

Для одинаковой логической даты оба DAG используют один раздел:

- исходный CSV: `s3://raw/nyc311_manhattan/ingested_on=<дата>/nyc311_manhattan_2025-01.csv`;
- подготовка и карантин: `s3://staging/nyc311_manhattan/source_ingested_on=<дата>/*.parquet`;
- витрина и показатели: `s3://mart/nyc311_manhattan/source_ingested_on=<дата>/*.parquet`.

Модель `staging` сохраняет обращения без критических нарушений. Две проверки
полноты проставляют флаги, но не удаляют строки. Модель `quarantine` сохраняет
исходные значения, коды и причины нарушений. В витрине и показателях
`NULL` означает неизвестную длительность, а ноль является измеренным значением.

Перед ручным запуском скопируйте `profiles.yml.example` в `profiles.yml`.
Стенд должен работать, а исходный CSV должен быть загружен. Сборка и граф:

```bash
vars='{"source_ingested_on":"2026-10-14","period_start":"2025-01-01","period_end":"2025-02-01"}'
uv run --env-file .env dbt build --project-dir dbt --profiles-dir dbt --vars "$vars"
uv run --env-file .env dbt docs generate --project-dir dbt --profiles-dir dbt --vars "$vars"
uv run --env-file .env dbt docs serve --project-dir dbt --profiles-dir dbt --port 8081
```

В dbt Docs откройте граф происхождения кнопкой в правом нижнем углу.
Полный граф показывает связи моделей, исходного CSV и тестов. При профиле
`:memory:` отдельный вызов генерации документации не видит сохранённый каталог
DuckDB из предыдущего запуска; связи берутся из манифеста проекта.
