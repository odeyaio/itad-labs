import hashlib
import json
import logging
from pathlib import Path
from typing import Any

import requests

from airflow.exceptions import AirflowException
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

RAW_BUCKET = "raw"


def load_to_raw(
    *,
    source_url: str,
    source_filename: str,
    dataset_slug: str,
    s3_conn_id: str,
    snapshot_path: str | None = None,
    **context: Any,
) -> str:
    key = f"{dataset_slug}/ingested_on={context['ds']}/{source_filename}"
    path = f"s3://{RAW_BUCKET}/{key}"
    s3_hook = S3Hook(aws_conn_id=s3_conn_id)

    if not s3_hook.check_for_bucket(bucket_name=RAW_BUCKET):
        raise AirflowException(
            "Бакет raw недоступен. Выполните docker compose up -d "
            "и проверьте подключение s3_conn. DAG не создаёт бакеты."
        )

    if snapshot_path is not None:
        source = Path(snapshot_path)
        payload = source.read_bytes()
        manifest = json.loads(source.with_name("manifest.json").read_text(encoding="utf-8"))
        digest = hashlib.sha256(payload).hexdigest()
        if source.name != manifest["filename"] or digest != manifest["sha256"]:
            raise AirflowException("Снимок CSV не соответствует manifest.json")

    if s3_hook.check_for_key(key=key, bucket_name=RAW_BUCKET):
        if snapshot_path is not None:
            raw = s3_hook.get_key(key=key, bucket_name=RAW_BUCKET).get()
            with raw["Body"] as body:
                stored_digest = hashlib.sha256(body.read()).hexdigest()
            if stored_digest != digest:
                raise AirflowException("В raw уже есть другой снимок для этой даты")
        logging.info("Объект уже существует, загрузка пропущена: %s", path)
        return path

    if snapshot_path is None:
        with requests.get(
            source_url,
            headers={"Accept-Encoding": "identity"},
            stream=True,
            timeout=(15, 120),
        ) as response:
            response.raise_for_status()
            # raw.read сохраняет байты даже при Content-Encoding: gzip.
            payload = response.raw.read(decode_content=False)

    s3_hook.load_bytes(bytes_data=payload, key=key, bucket_name=RAW_BUCKET, replace=False)
    logging.info(
        "Сохранено %s, размер %d байт, SHA-256 %s",
        path,
        len(payload),
        hashlib.sha256(payload).hexdigest(),
    )
    return path
