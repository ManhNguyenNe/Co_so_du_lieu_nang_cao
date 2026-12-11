"""
Bo sinh giao dich cho DB nguon (dung user bank_app).

Moi lenh chuyen tien di dung vong doi INIT -> PENDING -> SUCCESS/FAILED,
SUCCESS sinh 2 but toan No/Co va cap nhat so du trong cung 1 giao dich.

  python generator.py --accounts 200 --tps 20 --duration 120
"""
import argparse, os, random, time, uuid
from decimal import Decimal

import psycopg2

BRANCHES = ["HN01", "HN02", "HCM01", "HCM02", "DN01"]


def connect():
    return psycopg2.connect(
        host=os.environ["SOURCE_PG_HOST"], port=os.environ.get("SOURCE_PG_PORT", "5432"),
        dbname=os.environ["SOURCE_PG_DB"], user=os.environ["APP_DB_USER"],
        password=os.environ["APP_DB_PASSWORD"], application_name="txn_generator")


def ensure_accounts(conn, n):
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM accounts")
        have = cur.fetchone()[0]
        for i in range(have + 1, n + 1):
            cur.execute("""INSERT INTO accounts (account_id, customer_name, branch_id, balance)
                           VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING""",
                        (f"ACC{i:06d}", f"Khach hang {i}", random.choice(BRANCHES),
                         Decimal(random.randint(50, 500)) * 1_000_000))
        cur.execute("SELECT account_id FROM accounts WHERE status = 'ACTIVE'")
        ids = [r[0] for r in cur.fetchall()]
    conn.commit()
    return ids


def transfer(conn, ids, fail_rate):
    a, b = random.sample(ids, 2)
    amount = Decimal(random.randint(1, 500)) * 10_000
    tid = "TX" + uuid.uuid4().hex[:16].upper()
    with conn.cursor() as cur:
        cur.execute("INSERT INTO transactions (transaction_id, from_account, to_account, amount) "
                    "VALUES (%s, %s, %s, %s)", (tid, a, b, amount))
        conn.commit()
        cur.execute("UPDATE transactions SET status = 'PENDING' WHERE transaction_id = %s", (tid,))
        conn.commit()
        cur.execute("UPDATE accounts SET balance = balance - %s WHERE account_id = %s AND balance >= %s",
                    (amount, a, amount))
        if cur.rowcount != 1 or random.random() < fail_rate:
            conn.rollback()
            cur.execute("UPDATE transactions SET status = 'FAILED' WHERE transaction_id = %s", (tid,))
            conn.commit()
            return "FAILED"
        cur.execute("UPDATE accounts SET balance = balance + %s WHERE account_id = %s", (amount, b))
        cur.execute("""INSERT INTO ledger_entries (transaction_id, account_id, entry_type, amount)
                       VALUES (%s, %s, 'D', %s), (%s, %s, 'C', %s)""", (tid, a, amount, tid, b, amount))
        cur.execute("UPDATE transactions SET status = 'SUCCESS' WHERE transaction_id = %s", (tid,))
        conn.commit()
        return "SUCCESS"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--accounts", type=int, default=200)
    ap.add_argument("--tps", type=float, default=20)
    ap.add_argument("--duration", type=int, default=120, help="giay")
    ap.add_argument("--fail-rate", type=float, default=0.05)
    args = ap.parse_args()

    conn = connect()
    ids = ensure_accounts(conn, args.accounts)
    print(f"{len(ids)} tai khoan san sang. Sinh {args.tps} giao dich/giay trong {args.duration}s ...")
    stats = {"SUCCESS": 0, "FAILED": 0}
    end = time.time() + args.duration
    interval = 1.0 / args.tps
    while time.time() < end:
        t0 = time.time()
        stats[transfer(conn, ids, args.fail_rate)] += 1
        if sum(stats.values()) % 200 == 0:
            print(stats, flush=True)
        time.sleep(max(0.0, interval - (time.time() - t0)))
    print("Xong:", stats)


if __name__ == "__main__":
    main()
