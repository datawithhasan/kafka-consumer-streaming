# ============================================================
# Faker → Postgres (infinite insert until Ctrl+C)
# - Generates customers, accounts, transactions
# - Inserts into Postgres continuously
# - Proper KeyboardInterrupt + clean close
# ============================================================

import os
import time
import uuid
from faker import Faker
import psycopg2
from dotenv import load_dotenv
load_dotenv()


fake = Faker()


# ------------------------------------------------------------
# 1️⃣ Postgres Connection
# ------------------------------------------------------------
def get_pg_conn():
    return psycopg2.connect(
        host=os.getenv("PGHOST", "localhost"),
        port=int(os.getenv("PGPORT", "5432")),
        dbname=os.getenv("PGDATABASE", "banking"),
        user=os.getenv("PGUSER", "postgres"),
        password=os.getenv("PGPASSWORD", "postgres"),
    )


def main():
    print("🚀 Faker started: generating rows into Postgres (Ctrl+C to stop)")
    print(f"Postgres: {os.getenv('PGHOST')}:{os.getenv('PGPORT')} db={os.getenv('PGDATABASE')}")

    conn = get_pg_conn()
    cur = conn.cursor()

    try:
        while True:
            # -------------------------
            # 2) Build customer row
            # -------------------------
            customer_id = uuid.uuid4()
            name = fake.name()
            email = fake.email()
            phone = fake.phone_number()

            cur.execute(
                """
                INSERT INTO customers (customer_id, name, email, phone)
                VALUES (%s, %s, %s, %s)
                """,
                (str(customer_id), name, email, phone)
            )

            # -------------------------
            # 3) Build account row (linked to customer)
            # -------------------------
            account_id = uuid.uuid4()
            account_type = fake.random_element(elements=("CURRENT", "SAVINGS"))
            balance = round(fake.pyfloat(left_digits=4, right_digits=2, positive=True), 2)
            currency = "GBP"

            cur.execute(
                """
                INSERT INTO accounts (account_id, customer_id, account_type, balance, currency)
                VALUES (%s, %s, %s, %s, %s)
                """,
                (str(account_id), str(customer_id), account_type, balance, currency)
            )

            # -------------------------
            # 4) Build transaction row (linked to account)
            # -------------------------
            transaction_id = uuid.uuid4()
            amount = round(fake.pyfloat(left_digits=2, right_digits=2, positive=True), 2)
            if fake.boolean(chance_of_getting_true=70):
                amount = -amount  # debit

            merchant = fake.company()
            txn_status = fake.random_element(elements=("COMPLETED", "PENDING", "FAILED"))

            cur.execute(
                """
                INSERT INTO transactions (transaction_id, account_id, amount, merchant, txn_status)
                VALUES (%s, %s, %s, %s, %s)
                """,
                (str(transaction_id), str(account_id), amount, merchant, txn_status)
            )

            # -------------------------
            # 5) Commit all inserts
            # -------------------------
            conn.commit()

            print(f"✅ Inserted: customer={customer_id} account={account_id} txn={transaction_id}")

            # Control speed (1 row-set per second)
            time.sleep(1)

    except KeyboardInterrupt:
        print("\n🛑 Faker interrupted by user")

    finally:
        # Always close DB resources
        cur.close()
        conn.close()
        print("🔌 Postgres connection closed")


if __name__ == "__main__":
    main()
