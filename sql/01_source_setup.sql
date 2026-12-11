-- =====================================================================
-- CAU HINH DB NGUON (OLTP) CHO PIPELINE CDC  -  ban toi uu
-- Chay trong DBeaver bang user postgres (khuyen nghi PostgreSQL >= 16).
-- BAT CHE DO AUTO-COMMIT (CREATE DATABASE va ALTER SYSTEM khong chay trong transaction).
--   PHAN A: chay khi dang ket noi vao database "postgres"
--   PHAN B: chuyen ket noi sang database "bank_source" roi chay
-- =====================================================================

-- ======================= PHAN A (DB: postgres) =======================
CREATE DATABASE bank_source ENCODING 'UTF8' TEMPLATE template0;

-- User cua pipeline: chi doc + replication
CREATE ROLE cdc_user WITH LOGIN REPLICATION PASSWORD '__CDC_DB_PASSWORD__';
-- User cua ung dung (core banking gia lap): ghi du lieu, khong co quyen xoa
CREATE ROLE bank_app WITH LOGIN PASSWORD '__APP_DB_PASSWORD__';
GRANT CONNECT ON DATABASE bank_source TO cdc_user, bank_app;

-- Bao ve OLTP: truy van doi soat khong duoc chay qua lau / giu giao dich treo
ALTER ROLE cdc_user SET statement_timeout = '60s';
ALTER ROLE cdc_user SET idle_in_transaction_session_timeout = '60s';

-- !!! 2 cau duoi day KHONG chay duoc trong transaction: boi den RIENG tung cau,
-- !!! bat che do Auto-commit trong DBeaver roi nhan Ctrl+Enter.
-- Bao ve o dia OLTP: replication slot khong duoc giu WAL qua 10 GB
-- (pipeline chet lau ngay -> slot bi vo hieu thay vi lam day o dia may nguon)
ALTER SYSTEM SET max_slot_wal_keep_size = '10GB';
SELECT pg_reload_conf();

-- ===================== PHAN B (DB: bank_source) ======================

-- 1. Bang tai khoan ---------------------------------------------------
--    fillfactor 90: chua cho trong trong trang de UPDATE so du thanh HOT update
CREATE TABLE accounts (
    account_id    VARCHAR(20)   PRIMARY KEY,
    customer_name VARCHAR(100)  NOT NULL,
    branch_id     VARCHAR(10)   NOT NULL,
    currency      CHAR(3)       NOT NULL DEFAULT 'VND',
    balance       NUMERIC(18,2) NOT NULL DEFAULT 0 CHECK (balance >= 0),
    status        VARCHAR(10)   NOT NULL DEFAULT 'ACTIVE'
                  CHECK (status IN ('ACTIVE','LOCKED','CLOSED')),
    created_at    TIMESTAMPTZ   NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ   NOT NULL DEFAULT now()
) WITH (fillfactor = 90);

-- 2. Bang giao dich chuyen tien ---------------------------------------
--    Moi giao dich bi UPDATE 2 lan (PENDING, SUCCESS) -> fillfactor 85
CREATE TABLE transactions (
    transaction_id VARCHAR(30)   PRIMARY KEY,
    from_account   VARCHAR(20)   NOT NULL REFERENCES accounts(account_id),
    to_account     VARCHAR(20)   NOT NULL REFERENCES accounts(account_id),
    amount         NUMERIC(18,2) NOT NULL CHECK (amount > 0),
    currency       CHAR(3)       NOT NULL DEFAULT 'VND',
    status         VARCHAR(10)   NOT NULL DEFAULT 'INIT'
                   CHECK (status IN ('INIT','PENDING','SUCCESS','FAILED','REVERSED')),
    created_at     TIMESTAMPTZ   NOT NULL DEFAULT now(),
    updated_at     TIMESTAMPTZ   NOT NULL DEFAULT now(),
    CHECK (from_account <> to_account)
) WITH (fillfactor = 85);

-- Doi soat loc theo khoang thoi gian phat sinh (nua mo [a, b))
CREATE INDEX idx_tx_created_at ON transactions (created_at);
-- Lich su giao dich cua 1 tai khoan + phuc vu khoa ngoai
CREATE INDEX idx_tx_from_acct  ON transactions (from_account, created_at DESC);
CREATE INDEX idx_tx_to_acct    ON transactions (to_account,   created_at DESC);
-- updated_at thay doi moi lan UPDATE: dung BRIN (nho, re khi ghi; PG16+ van cho HOT update)
CREATE INDEX brin_tx_updated_at ON transactions USING brin (updated_at);

-- 3. Bang but toan so cai ---------------------------------------------
--    Chi INSERT, khong UPDATE. Moi giao dich co dung 1 dong No va 1 dong Co
--    (dao giao dich = tao giao dich moi, khong ghi them vao giao dich cu).
CREATE TABLE ledger_entries (
    entry_id       BIGINT        GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    transaction_id VARCHAR(30)   NOT NULL REFERENCES transactions(transaction_id),
    account_id     VARCHAR(20)   NOT NULL REFERENCES accounts(account_id),
    entry_type     CHAR(1)       NOT NULL CHECK (entry_type IN ('D','C')),
    amount         NUMERIC(18,2) NOT NULL CHECK (amount > 0),
    created_at     TIMESTAMPTZ   NOT NULL DEFAULT now(),
    CONSTRAINT uq_le_txn_side UNIQUE (transaction_id, entry_type)
);
-- uq_le_txn_side da phuc vu tra cuu theo transaction_id -> khong can index rieng
CREATE INDEX idx_le_account    ON ledger_entries (account_id, created_at DESC);
CREATE INDEX idx_le_created_at ON ledger_entries (created_at);

-- 4. Trigger: tu ghi updated_at, khoa created_at (event time khong duoc sua)
CREATE OR REPLACE FUNCTION set_updated_at() RETURNS trigger AS $$
BEGIN
    NEW.created_at := OLD.created_at;
    NEW.updated_at := clock_timestamp();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_accounts_updated     BEFORE UPDATE ON accounts
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();
CREATE TRIGGER trg_transactions_updated BEFORE UPDATE ON transactions
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

-- 5. Bang heartbeat cho Debezium --------------------------------------
--    Debezium ghi 1 dong moi 10 giay -> replication slot luon tien len,
--    ke ca khi 3 bang nghiep vu khong co thay doi (tranh WAL bi giu lai).
CREATE TABLE debezium_heartbeat (
    id SMALLINT    PRIMARY KEY,
    ts TIMESTAMPTZ NOT NULL
);
INSERT INTO debezium_heartbeat VALUES (1, now());

-- 6. Phan quyen -------------------------------------------------------
GRANT USAGE ON SCHEMA public TO cdc_user, bank_app;
GRANT SELECT ON accounts, transactions, ledger_entries TO cdc_user;
GRANT SELECT, INSERT, UPDATE ON debezium_heartbeat TO cdc_user;
GRANT SELECT, INSERT, UPDATE ON accounts, transactions TO bank_app;
GRANT SELECT, INSERT ON ledger_entries TO bank_app;

-- 7. Publication cho Debezium (pgoutput) ------------------------------
CREATE PUBLICATION dbz_pub
    FOR TABLE accounts, transactions, ledger_entries, debezium_heartbeat;

-- 8. Kiem tra ---------------------------------------------------------
SELECT version();                                                -- nen >= 16
SHOW wal_level;                                                  -- logical
SHOW max_slot_wal_keep_size;                                     -- 10GB
SELECT tablename FROM pg_publication_tables WHERE pubname = 'dbz_pub';   -- 4 dong
SELECT rolname, rolreplication FROM pg_roles WHERE rolname IN ('cdc_user','bank_app');
