-- ============================================================
-- PART 2) init.sql for Postgres (tables + status columns)
-- - Adds a status workflow so producer can safely resume:
--     NEW -> IN_PROGRESS -> SENT
-- - Adds last_error fields for visibility
-- ============================================================

CREATE TABLE IF NOT EXISTS customers (
  customer_id UUID PRIMARY KEY,
  name TEXT NOT NULL,
  email TEXT NOT NULL,
  phone TEXT,
  created_at TIMESTAMP DEFAULT NOW(),

  -- workflow columns
  status TEXT NOT NULL DEFAULT 'NEW',                -- NEW / IN_PROGRESS / SENT
  processing_started_at TIMESTAMP,
  sent_at TIMESTAMP,
  last_error TEXT
);

CREATE TABLE IF NOT EXISTS accounts (
  account_id UUID PRIMARY KEY,
  customer_id UUID NOT NULL REFERENCES customers(customer_id),
  account_type TEXT NOT NULL,
  balance NUMERIC(12,2) NOT NULL,
  currency TEXT NOT NULL,
  created_at TIMESTAMP DEFAULT NOW(),

  -- workflow columns
  status TEXT NOT NULL DEFAULT 'NEW',
  processing_started_at TIMESTAMP,
  sent_at TIMESTAMP,
  last_error TEXT
);

CREATE TABLE IF NOT EXISTS transactions (
  transaction_id UUID PRIMARY KEY,
  account_id UUID NOT NULL REFERENCES accounts(account_id),
  amount NUMERIC(12,2) NOT NULL,
  merchant TEXT NOT NULL,

  -- business status
  txn_status TEXT NOT NULL, -- COMPLETED / PENDING / FAILED

  created_at TIMESTAMP DEFAULT NOW(),

  -- workflow status (for producer)
  sync_status TEXT NOT NULL DEFAULT 'NEW',   -- NEW / IN_PROGRESS / SENT
  processing_started_at TIMESTAMP,
  sent_at TIMESTAMP,
  last_error TEXT
);

