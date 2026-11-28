"""Rebuild the nine Lab 4 mart columns from the pinned repository CSV."""
from hashlib import sha256
from pathlib import Path

import duckdb

root = Path(__file__).resolve().parents[1]
source = root / "data/source/nyc311_manhattan_2025-01.csv"
output = root / "data/local/service_requests.parquet"
expected = "645bfe253cf4705f35d9381cc26d456b722c18e0bbc96562b4d7e54f247294d8"
if sha256(source.read_bytes()).hexdigest() != expected:
    raise ValueError("Исходный CSV не совпадает со снимком из manifest.json")
output.parent.mkdir(parents=True, exist_ok=True)
with duckdb.connect() as con:
    con.execute("""
        CREATE TABLE mart AS
        WITH typed AS (
            SELECT trim(unique_key) AS unique_key,
                   try_cast(created_date AS TIMESTAMP) AS created_date,
                   try_cast(closed_date AS TIMESTAMP) AS closed_date,
                   nullif(trim(complaint_type), '') AS complaint_type,
                   nullif(trim(agency), '') AS agency
            FROM read_csv(?, all_varchar = true)
            WHERE upper(trim(borough)) = 'MANHATTAN'
        )
        SELECT unique_key, created_date, closed_date, complaint_type, agency,
               1::INTEGER AS request_count,
               date_diff('microsecond', created_date, closed_date) / 3600000000.0
                   AS resolution_hours,
               complaint_type IS NULL AS quality_missing_complaint_type,
               agency IS NULL AS quality_missing_agency
        FROM typed
        WHERE created_date >= TIMESTAMP '2025-01-01'
          AND created_date < TIMESTAMP '2025-02-01'
          AND (closed_date IS NULL OR closed_date >= created_date)
    """, [str(source)])
    counts = con.execute("""
        SELECT count(*), count(DISTINCT unique_key), count(resolution_hours),
               count(*) FILTER (WHERE resolution_hours = 0),
               count(*) FILTER (WHERE quality_missing_complaint_type OR quality_missing_agency)
        FROM mart
    """).fetchone()
    if counts != (61304, 61304, 60268, 933, 0):
        raise ValueError(f"Снимок не совпал с контрольными итогами ЛР № 4 и № 5: {counts}")
    sql_path = "'" + str(output).replace("'", "''") + "'"
    con.execute(f"COPY (SELECT * FROM mart ORDER BY unique_key) TO {sql_path} (FORMAT PARQUET)")
print(output)
