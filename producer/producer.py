# # Import built-in modules
# import os
# import json
# import time

# # Kafka Producer (install: pip install confluent-kafka)
# from confluent_kafka import Producer

# # Postgres client (install: pip install psycopg2-binary)
# import psycopg2
# from psycopg2.extras import RealDictCursor


# # ------------------------------------------------------------
# # 1️⃣ Kafka Producer Configuration
# # ------------------------------------------------------------
# # 'bootstrap.servers' tells the producer where Kafka broker is running.
# # If Kafka is running on your Mac -> use 'localhost:9092'
# # If Kafka is running inside Docker and this script is also inside Docker -> use 'kafka:29092'
# #
# producer_config = {
#     'bootstrap.servers': 'localhost:9092'
# }


# # ------------------------------------------------------------
# # 2️⃣ Create Producer Instance
# # ------------------------------------------------------------
# # This creates a Kafka Producer object using the configuration above.
# #
# producer = Producer(producer_config)


# # ------------------------------------------------------------
# # 3️⃣ Delivery Callback Function
# # ------------------------------------------------------------
# # Kafka calls this automatically after it tries to deliver a message.
# #
# # Parameters:
# #   err -> Error object (None if message was delivered successfully)
# #   msg -> Message metadata object (topic, partition, offset, timestamp, key, value, etc.)
# #
# def delivery_report(err, msg):

#     # If delivery failed
#     if err:
#         print(f'❌ Message delivery failed: {err}')

#     # If delivery succeeded
#     else:
#         print(
#             f'✅ Message delivered {msg.value().decode("utf-8")} '
#             f'to {msg.topic()} [{msg.partition()}] '
#             f'at offset {msg.offset()}'
#         )
#         # Optional: show available message metadata methods/attributes
#         # print(dir(msg))


# # ------------------------------------------------------------
# # 4️⃣ Create Sample Data (Customers, Accounts, Transactions)
# # ------------------------------------------------------------
# # We create 3 different "table rows" (Python dicts),
# # and we will send each to its own Kafka topic:
# #   - customers     -> topic "customers"
# #   - accounts      -> topic "accounts"
# #   - transactions  -> topic "transactions"
# #

# # ---- Customer row ----
# customer = {
#     'customer_id': str(uuid.uuid4()),     # Unique customer ID
#     'name': 'Hasan',                 # Customer name
#     'email': 'hasan@example.com',    # Example email
#     'phone': '+44 7000 000000'            # Example phone
# }

# # ---- Account row ----
# account = {
#     'account_id': str(uuid.uuid4()),      # Unique account ID
#     'customer_id': customer['customer_id'],  # Link account to customer
#     'account_type': 'CURRENT',            # CURRENT / SAVINGS, etc.
#     'balance': 2250.75,                   # Current balance
#     'currency': 'GBP'                     # Currency
# }

# # ---- Transaction row ----
# transaction = {
#     'transaction_id': str(uuid.uuid4()),  # Unique transaction ID
#     'account_id': account['account_id'],  # Link transaction to account
#     'amount': -10.50,                     # Negative = debit, Positive = credit
#     'merchant': 'Tesco',                  # Example merchant
#     'status': 'COMPLETED'                 # COMPLETED / PENDING / FAILED
# }


# # ------------------------------------------------------------
# # 5️⃣ Convert Python Dictionaries to JSON Bytes
# # ------------------------------------------------------------
# # Kafka expects message values as bytes.
# # Step 1: Convert dict -> JSON string
# # Step 2: Encode JSON string -> UTF-8 bytes
# #
# customer_value = json.dumps(customer).encode('utf-8')
# account_value = json.dumps(account).encode('utf-8')
# transaction_value = json.dumps(transaction).encode('utf-8')


# # ------------------------------------------------------------
# # 6️⃣ Produce (Send) Messages to Kafka (3 topics)
# # ------------------------------------------------------------
# # Each table row goes to its own topic:
# #   customers     -> topic "customers"
# #   accounts      -> topic "accounts"
# #   transactions  -> topic "transactions"
# #
# # callback=delivery_report will print success/failure for each message.
# #
# producer.produce(
#     topic='customers',
#     value=customer_value,
#     callback=delivery_report
# )

# producer.produce(
#     topic='accounts',
#     value=account_value,
#     callback=delivery_report
# )

# producer.produce(
#     topic='transactions',
#     value=transaction_value,
#     callback=delivery_report
# )


# # ------------------------------------------------------------
# # 7️⃣ Flush Producer
# # ------------------------------------------------------------
# # flush() waits until all queued messages are delivered before program exits.
# # Since produce() is async, flush() ensures all 3 messages are actually sent.
# #
# producer.flush()
# print("🎯 Done: Sent 1 message each to customers, accounts, transactions.")





# ----------------------------------------------------------------------------------------------------------



# ============================================================
# Producer: Postgres  → Kafka (customers/accounts/transactions)
# - Reads ONLY new rows from Postgres (not sent yet)
# - Sends them to 3 Kafka topics (customers, accounts, transactions)
# - More reliable than the simple version:
#     * Uses a "status" column: NEW -> IN_PROGRESS -> SENT
#     * Uses SELECT ... FOR UPDATE SKIP LOCKED to avoid double-processing
#     * Commits offsets to DB only AFTER Kafka flush succeeds
# ============================================================

import os
import json
import time
from datetime import datetime

from confluent_kafka import Producer

import psycopg2
from psycopg2.extras import RealDictCursor

from dotenv import load_dotenv
load_dotenv()  # <-- loads .env from project root



# ------------------------------------------------------------
# 1️⃣ Kafka Producer Configuration
# ------------------------------------------------------------
# If Kafka is running on your Mac -> localhost:9092
# If Kafka is running inside Docker and this script is also inside Docker -> kafka:29092
#
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

producer_config = {
    "bootstrap.servers": KAFKA_BOOTSTRAP
}

producer = Producer(producer_config)


# ------------------------------------------------------------
# 2️⃣ Delivery Callback Function
# ------------------------------------------------------------
# Kafka calls this automatically after it tries to deliver a message.
# err == None means success. Otherwise it's an error object.
#
def delivery_report(err, msg):
    if err:
        print(f"❌ Delivery failed: {err}")
    else:
        print(
            f"✅ Delivered to {msg.topic()} [{msg.partition()}] "
            f"offset={msg.offset()}"
        )


# ------------------------------------------------------------
# 3️⃣ Postgres Connection Helper
# ------------------------------------------------------------
# Reads connection values from environment (.env).
#
def get_pg_conn():
    return psycopg2.connect(
        host=os.getenv("PGHOST", "localhost"),
        port=int(os.getenv("PGPORT", "5432")),
        dbname=os.getenv("PGDATABASE", "banking"),
        user=os.getenv("PGUSER", "postgres"),
        password=os.getenv("PGPASSWORD", "postgres"),
    )


# ------------------------------------------------------------
# 4️⃣ Fetch + Lock NEW rows (safe pattern)
# ------------------------------------------------------------
# This function:
# 1) Starts a DB transaction
# 2) Selects rows with status='NEW'
# 3) Locks them (FOR UPDATE SKIP LOCKED)
#    - "FOR UPDATE" locks the rows so nobody else can take them
#    - "SKIP LOCKED" means if another worker already locked some rows,
#      we skip them and move on (prevents duplicate processing)
# 4) Immediately marks them as IN_PROGRESS (still inside same transaction)
# 5) Commits transaction (locks released but status prevents re-processing)
#
def fetch_and_mark_in_progress(conn, table_name: str, id_col: str, batch_size: int):
    """
    Fetch rows where status='NEW', lock them, mark IN_PROGRESS, return rows.
    Works for customers/accounts/transactions (all have 'status' now).
    """
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        # 1) Select NEW rows and lock them so no other worker takes them
        cur.execute(
            f"""
            SELECT *
            FROM {table_name}
            WHERE status = 'NEW'
            ORDER BY created_at ASC
            LIMIT %s
            FOR UPDATE SKIP LOCKED
            """,
            (batch_size,)
        )
        rows = cur.fetchall()

        # If no rows, return empty list (prevents crashes)
        if not rows:
            conn.rollback()
            return []

        # 2) Collect IDs of selected rows
        ids = [r[id_col] for r in rows]

        # 3) Mark them as IN_PROGRESS
        cur.execute(
            f"""
            UPDATE {table_name}
            SET status = 'IN_PROGRESS',
                processing_started_at = NOW()
            WHERE {id_col} = ANY(%s::uuid[])
            """,
            (ids,)
        )

        conn.commit()
        return rows


# ------------------------------------------------------------
# 5️⃣ Mark rows as SENT (after Kafka flush succeeds)
# ------------------------------------------------------------
def mark_as_sent(conn, table_name: str, id_col: str, ids):
    with conn.cursor() as cur:
        cur.execute(
            f"""
            UPDATE {table_name}
            SET status = 'SENT',
                sent_at = NOW()
            WHERE {id_col} = ANY(%s::uuid[])
            """,
            (ids,)
        )
        conn.commit()


# ------------------------------------------------------------
# 6️⃣ If Kafka send fails, revert rows back to NEW
# ------------------------------------------------------------
# So they can be retried later.
#
def revert_to_new(conn, table_name: str, id_col: str, ids, error_message: str):
    with conn.cursor() as cur:
        cur.execute(
            f"""
            UPDATE {table_name}
            SET status = 'NEW',
                last_error = %s,
                processing_started_at = NULL
            WHERE {id_col} = ANY(%s::uuid[])
            """,
            (error_message[:500], ids)
        )
        conn.commit()


# ------------------------------------------------------------
# 7️⃣ Send table rows to Kafka (safe + retryable)
# ------------------------------------------------------------
def send_table_rows(conn, table_name: str, topic: str, id_col: str, batch_size: int = 100):
    """
    Safe pipeline:
      - lock + mark IN_PROGRESS
      - produce messages
      - flush
      - mark SENT if successful
      - revert to NEW if failed
    """
    rows = fetch_and_mark_in_progress(conn, table_name, id_col, batch_size)

    if not rows:
        return 0

    ids = [r[id_col] for r in rows]

    try:
        # Produce each row to Kafka
        for row in rows:
            # Convert dict -> JSON -> bytes
            value = json.dumps(row, default=str).encode("utf-8")

            producer.produce(
                topic=topic,
                value=value,
                callback=delivery_report
            )

            # Serve delivery callbacks (non-blocking)
            producer.poll(0)

        # Wait for Kafka to deliver all messages
        # If Kafka is down, flush may raise/timeout depending on configuration
        producer.flush()

        # Mark DB rows as SENT after Kafka delivery
        mark_as_sent(conn, table_name, id_col, ids)

        return len(rows)

    except Exception as e:
        # If anything failed, revert rows back to NEW so they can be retried
        revert_to_new(conn, table_name, id_col, ids, str(e))
        print(f"❌ Error sending {table_name} batch to Kafka: {e}")
        return 0


# ------------------------------------------------------------
# 8️⃣ Main Loop
# ------------------------------------------------------------
def main():
    print("🚀 Producer started: Postgres → Kafka (safe mode)")
    print(f"Kafka bootstrap: {KAFKA_BOOTSTRAP}")
    print(f"Postgres: {os.getenv('PGHOST')}:{os.getenv('PGPORT')} db={os.getenv('PGDATABASE')}")

    conn = get_pg_conn()

    try:
        while True:
            c = send_table_rows(conn, "customers", "customers", "customer_id", batch_size=100)
            a = send_table_rows(conn, "accounts", "accounts", "account_id", batch_size=100)
            t = send_table_rows(conn, "transactions", "transactions", "transaction_id", batch_size=200)

            if c or a or t:
                print(f"📤 Sent: customers={c}, accounts={a}, transactions={t}")
            else:
                # No NEW rows found
                time.sleep(1)

    except KeyboardInterrupt:
        print("\n🛑 Producer interrupted by user")

    finally:
        try:
            producer.flush()
        except Exception:
            pass
        conn.close()
        print("🔌 Postgres connection closed")


if __name__ == "__main__":
    main()
