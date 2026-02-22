from __future__ import annotations

import os
import tempfile
from datetime import datetime

import boto3
from botocore.config import Config
from airflow import DAG
from airflow.decorators import task
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook


SNOWFLAKE_CONN_ID = "snowflake_default"

SF_DB = "KAFKA_CONSUMER_STREAMING"
SF_SCHEMA = "RAW"
FILE_FORMAT_FQN = f"{SF_DB}.{SF_SCHEMA}.JSON_FF"
STAGE_FQN = f"{SF_DB}.{SF_SCHEMA}.INTERNAL_STAGE"

RAW_TABLES = {
    "customers": f"{SF_DB}.{SF_SCHEMA}.CUSTOMERS_RAW",
    "accounts": f"{SF_DB}.{SF_SCHEMA}.ACCOUNTS_RAW",
    "transactions": f"{SF_DB}.{SF_SCHEMA}.TRANSACTIONS_RAW",
}

# MinIO (Airflow runs inside Docker)
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT_DOCKER", "http://banking_minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "banking")

# bucket=banking, so key starts from "bronze/..."
PREFIXES = {
    "customers": "bronze/banking/customers/",
    "accounts": "bronze/banking/accounts/",
    "transactions": "bronze/banking/transactions/",
}


def get_s3():
    endpoint = (os.getenv("MINIO_ENDPOINT_DOCKER") or "http://banking_minio:9000").strip()
    access = (os.getenv("MINIO_ROOT_USER") or "").strip()
    secret = (os.getenv("MINIO_ROOT_PASSWORD") or "").strip()

    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access,
        aws_secret_access_key=secret,
        region_name="us-east-1",
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


with DAG(
    dag_id="minio_to_snowflake_raw_simple",
    start_date=datetime(2026, 2, 1),
    schedule=None,   # manual for now
    catchup=False,
    tags=["minio", "snowflake"],
) as dag:

    @task
    def load_topic(topic: str, max_files: int = 20) -> str:
        print(f"--- Loading topic={topic} ---")
        print(f"MinIO endpoint: {MINIO_ENDPOINT}")
        print(f"Bucket: {MINIO_BUCKET}")
        print(f"Prefix: {PREFIXES[topic]}")

        s3 = get_s3()

        # 1) list keys
        keys = []
        token = None
        while True:
            kwargs = {"Bucket": MINIO_BUCKET, "Prefix": PREFIXES[topic], "MaxKeys": 1000}
            if token:
                kwargs["ContinuationToken"] = token
            resp = s3.list_objects_v2(**kwargs)
            for obj in resp.get("Contents", []):
                k = obj["Key"]
                if k.endswith(".json"):
                    keys.append(k)
            if resp.get("IsTruncated"):
                token = resp.get("NextContinuationToken")
            else:
                break

        print(f"Found {len(keys)} files total in MinIO for {topic}")
        if not keys:
            return f"{topic}: no files found"

        hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)
        conn = hook.get_conn()
        cur = conn.cursor()

        try:
            cur.execute(f"USE DATABASE {SF_DB}")
            cur.execute(f"USE SCHEMA {SF_SCHEMA}")

            # 2) already loaded
            cur.execute("SELECT source_key FROM LOAD_LOG WHERE topic = %s", (topic,))
            loaded = {r[0] for r in cur.fetchall()}

            new_keys = [k for k in sorted(keys) if k not in loaded]
            print(f"New files to load for {topic}: {len(new_keys)}")

            if not new_keys:
                return f"{topic}: 0 new files"

            new_keys = new_keys[:max_files]
            stage_path = f"@{STAGE_FQN}/{topic}/"
            raw_table = RAW_TABLES[topic]

            loaded_count = 0
            with tempfile.TemporaryDirectory() as tmpdir:
                for key in new_keys:
                    filename = os.path.basename(key)
                    local_path = os.path.join(tmpdir, filename)

                    print(f"Downloading {key} ...")
                    s3.download_file(MINIO_BUCKET, key, local_path)

                    print(f"PUT to Snowflake stage: {filename}")
                    cur.execute(f"PUT file://{local_path} {stage_path} AUTO_COMPRESS=FALSE OVERWRITE=TRUE")

                    print(f"COPY INTO {raw_table} from {filename}")
                    cur.execute(f"""
COPY INTO {raw_table} (payload, source_key, topic, loaded_at)
FROM (
  SELECT $1::variant, '{key}', '{topic}', CURRENT_TIMESTAMP()
  FROM {stage_path}{filename}
)
FILE_FORMAT=(FORMAT_NAME={FILE_FORMAT_FQN})
ON_ERROR='CONTINUE';
""")

                    cur.execute(
                        """
                        INSERT INTO LOAD_LOG (source_key, topic)
                        SELECT %s, %s
                        WHERE NOT EXISTS (SELECT 1 FROM LOAD_LOG WHERE source_key = %s)
                        """,
                        (key, topic, key),
                    )

                    loaded_count += 1

            conn.commit()
            return f"{topic}: loaded {loaded_count} files"

        finally:
            cur.close()
            conn.close()

    # ✅ unique task ids (clean UI + logs)
    load_topic.override(task_id="load_customers")("customers")
    load_topic.override(task_id="load_accounts")("accounts")
    load_topic.override(task_id="load_transactions")("transactions")