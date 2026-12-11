import argparse
import hashlib
import json
import os
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

import boto3
import duckdb
from botocore.config import Config

ROOT = Path(__file__).resolve().parents[1]
DATASET = "nyc311_manhattan"
METRICS = (
    "overall_metrics",
    "agency_metrics",
    "agency_complaint_metrics",
    "resolution_distribution",
)
PARQUET_MODELS = {
    "staging": ("staging", "quarantine"),
    "mart": ("service_requests", *METRICS),
}


def digest(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def notebook_sql() -> dict[str, str]:
    notebook = json.loads((ROOT / "notebooks/calculate_metrics.ipynb").read_text(encoding="utf-8"))
    queries = [
        query
        for cell in notebook["cells"]
        if cell["cell_type"] == "code"
        for query in "".join(cell["source"]).split('"""')
    ]
    tables = {}
    for model in METRICS:
        marker = f"CREATE OR REPLACE TEMP TABLE {model} AS"
        matches = [query for query in queries if marker in query]
        if len(matches) != 1:
            raise ValueError(f"В ноутбуке ожидался один SQL расчёта {model}")
        tables[model] = matches[0].replace(marker, f"CREATE TEMP TABLE ref_{model} AS", 1)
    return tables


def verify(ingested_on: date, reference_mart: Path) -> dict:
    endpoint = os.environ.get("S3_ENDPOINT", "localhost:8333")
    s3 = boto3.client(
        "s3",
        endpoint_url=f"http://{endpoint}",
        aws_access_key_id=os.environ["S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["S3_SECRET_KEY"],
        region_name="us-east-1",
        config=Config(s3={"addressing_style": "path"}),
    )
    manifest = json.loads((ROOT / "data/source/manifest.json").read_text(encoding="utf-8"))
    raw_key = f"{DATASET}/ingested_on={ingested_on}/{manifest['filename']}"
    prefix = f"{DATASET}/source_ingested_on={ingested_on}"
    with TemporaryDirectory(prefix="itad-verification-") as directory, duckdb.connect() as con:
        work = Path(directory)
        raw = work / manifest["filename"]
        s3.download_file("raw", raw_key, str(raw))
        fingerprints = {f"raw/{raw_key}": digest(raw)}
        if fingerprints[f"raw/{raw_key}"] != manifest["sha256"]:
            raise ValueError("CSV в raw не совпадает с закреплённым снимком из manifest.json")

        for bucket, models in PARQUET_MODELS.items():
            for model in models:
                filename = f"{model}.parquet"
                parquet = work / filename
                key = f"{prefix}/{filename}"
                s3.download_file(bucket, key, str(parquet))
                fingerprints[f"{bucket}/{key}"] = digest(parquet)
                con.read_parquet(str(parquet)).create_view(model)

        con.read_parquet(str(reference_mart)).create_view("analysis_base")
        for sql in notebook_sql().values():
            con.execute(sql)

        pairs = [("service_requests", "analysis_base"), *[(m, f"ref_{m}") for m in METRICS]]
        differences = {}
        for actual, expected in pairs:
            count = con.execute(f"""
                SELECT count(*) FROM (
                    (SELECT * FROM {actual} EXCEPT ALL SELECT * FROM {expected})
                    UNION ALL
                    (SELECT * FROM {expected} EXCEPT ALL SELECT * FROM {actual})
                )
            """).fetchone()[0]
            if count:
                raise ValueError(f"{actual}: различий с эталоном {count}")
            differences[actual] = count

        staging = con.execute("SELECT count(*) FROM staging").fetchone()[0]
        quarantine = con.execute("SELECT count(*) FROM quarantine").fetchone()[0]
        if staging + quarantine != manifest["row_count"]:
            raise ValueError("Сумма строк staging и карантина не равна числу исходных обращений")

    return {
        "staging": staging,
        "quarantine": quarantine,
        "diffs": differences,
        "sha256": fingerprints,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Сверка ЛР 8 с закреплёнными данными и ЛР 4–7")
    parser.add_argument("--date", type=date.fromisoformat, default=date(2026, 10, 14))
    parser.add_argument(
        "--reference-mart", type=Path, default=ROOT / "data/local/service_requests.parquet"
    )
    args = parser.parse_args()
    print(json.dumps(verify(args.date, args.reference_mart), indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
