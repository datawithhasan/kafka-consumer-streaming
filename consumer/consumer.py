# ============================================================
# Kafka Consumer → MinIO (Environment-driven configuration)
# ============================================================

import os
import json
import uuid
from datetime import datetime, timezone

from dotenv import load_dotenv
load_dotenv()

from confluent_kafka import Consumer, KafkaException

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError


# ------------------------------------------------------------
# 1️⃣ Load configuration from environment (.env)
# ------------------------------------------------------------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
GROUP_ID = os.getenv("KAFKA_GROUP_ID")
AUTO_OFFSET_RESET = os.getenv("KAFKA_AUTO_OFFSET_RESET", "earliest")

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT")
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD")
MINIO_BUCKET = os.getenv("MINIO_BUCKET")


# ------------------------------------------------------------
# 2️⃣ Create Kafka Consumer
# ------------------------------------------------------------
consumer_config = {
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "group.id": GROUP_ID,
    "auto.offset.reset": AUTO_OFFSET_RESET,
    "enable.auto.commit": False,  # Manual commit after MinIO upload
}

consumer = Consumer(consumer_config)
consumer.subscribe(["customers", "accounts", "transactions"])

print("🟢 Consumer started")
print(f"Kafka: {KAFKA_BOOTSTRAP}")
print(f"Group ID: {GROUP_ID}")


# ------------------------------------------------------------
# 3️⃣ Create MinIO Client (S3 compatible)
# ------------------------------------------------------------
s3 = boto3.client(
    "s3",
    endpoint_url=MINIO_ENDPOINT,
    aws_access_key_id=MINIO_ACCESS_KEY,
    aws_secret_access_key=MINIO_SECRET_KEY,
    config=Config(signature_version="s3v4"),
    region_name="us-east-1",
)


def ensure_bucket_exists(bucket_name: str):
    try:
        s3.head_bucket(Bucket=bucket_name)
    except ClientError:
        s3.create_bucket(Bucket=bucket_name)
        print(f"✅ Created bucket: {bucket_name}")


# ------------------------------------------------------------
# 4️⃣ Build object key (folder structure)
# ------------------------------------------------------------
def build_object_key(topic: str, partition: int, offset: int):
    now = datetime.now(timezone.utc)
    date_path = now.strftime("%Y/%m/%d")

    unique = uuid.uuid4().hex

    return (
        f"bronze/banking/{topic}/{date_path}/"
        f"{topic}_p{partition}_o{offset}_{unique}.json"
    )


# ------------------------------------------------------------
# 5️⃣ Main consume loop
# ------------------------------------------------------------
try:
    ensure_bucket_exists(MINIO_BUCKET)

    while True:
        msg = consumer.poll(1.0)

        if msg is None:
            continue

        if msg.error():
            raise KafkaException(msg.error())

        # Decode message
        message_str = msg.value().decode("utf-8")
        payload = json.loads(message_str)

        topic = msg.topic()
        partition = msg.partition()
        offset = msg.offset()

        # Upload to MinIO
        object_key = build_object_key(topic, partition, offset)

        s3.put_object(
            Bucket=MINIO_BUCKET,
            Key=object_key,
            Body=json.dumps(payload, default=str).encode("utf-8"),
            ContentType="application/json",
        )

        print(f"📦 Uploaded: s3://{MINIO_BUCKET}/{object_key}")

        # Commit offset ONLY after successful upload
        consumer.commit(message=msg)
        print(f"✅ Offset committed: {topic}[{partition}]@{offset}")

except KeyboardInterrupt:
    print("\n🛑 Consumer interrupted by user")

except Exception as e:
    print(f"❌ Consumer error: {e}")

finally:
    consumer.close()
    print("🔌 Consumer connection closed")
