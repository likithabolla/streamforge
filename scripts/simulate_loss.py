"""Simulate data loss: delete one wiki's rows from the consumer database (or just report)."""
import argparse
import sqlite3
from pathlib import Path

DB = Path(__file__).resolve().parent.parent / "consumer" / "processed.db"

p = argparse.ArgumentParser()
p.add_argument("--wiki", help="wiki to delete (default: the wiki with the most rows)")
p.add_argument("--report", action="store_true", help="only print counts, delete nothing")
args = p.parse_args()

conn = sqlite3.connect(DB, timeout=10)
total = conn.execute("select count(*) from events").fetchone()[0]
wiki = args.wiki or conn.execute(
    "select wiki from events group by wiki order by count(*) desc limit 1").fetchone()[0]
n = conn.execute("select count(*) from events where wiki=?", (wiki,)).fetchone()[0]
print(f"total rows: {total} | wiki '{wiki}': {n} rows")

if not args.report:
    conn.execute("delete from events where wiki=?", (wiki,))
    conn.commit()
    after = conn.execute("select count(*) from events").fetchone()[0]
    print(f"DELETED {n} rows for '{wiki}'. total rows now: {after}")
conn.close()