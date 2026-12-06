#!/usr/bin/env python3
"""Read-only report of active subscribers eligible for unseen catalog lots."""

import argparse
import json
import sqlite3


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--db", required=True)
    parser.add_argument("--catalog", required=True)
    args = parser.parse_args()
    rows = json.load(open(args.catalog, encoding="utf-8"))
    db = sqlite3.connect(f"file:{args.db}?mode=ro", uri=True)
    db.row_factory = sqlite3.Row
    report = []
    for sub in db.execute("SELECT * FROM subscriptions WHERE state='active'"):
        seen = set(json.loads(sub["seen"]))
        categories = json.loads(sub["categories"])
        watched = {value[5:] for value in categories if value.startswith("lote:")}
        fresh = []
        for row in rows:
            interested = not categories or row["category_slug"] in categories or row["code"] in watched
            available = db.execute("SELECT 1 FROM stock WHERE code=? AND state='available'", (row["code"],)).fetchone()
            if row["code"] not in seen and interested and available:
                fresh.append(row["code"])
        report.append({"email": sub["email"], "categories": categories, "fresh": fresh})
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
