#!/usr/bin/env python3
"""Read-only inspection of matching customers in the live storefront SQLite DB."""

import argparse
import json
import sqlite3


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--db", required=True)
    parser.add_argument("--query", required=True)
    args = parser.parse_args()
    db = sqlite3.connect(f"file:{args.db}?mode=ro", uri=True)
    db.row_factory = sqlite3.Row
    words = [word.lower() for word in args.query.split()]
    rows = db.execute(
        """SELECT u.id,u.name,u.email,u.created,m.linked_to,
        (SELECT count(*) FROM orders o WHERE o.user_id=u.id) AS orders,
        (SELECT count(*) FROM manual_drafts d WHERE json_extract(d.payload,'$.client_id')=u.id AND d.order_id IS NULL) AS drafts,
        (SELECT payload FROM billing_profiles b WHERE b.owner=u.id) AS profile
        FROM users u LEFT JOIN manual_clients m ON m.user_id=u.id
        WHERE u.role='customer' ORDER BY u.created"""
    ).fetchall()
    matches = []
    for row in rows:
        searchable = " ".join([row["name"] or "", row["email"] or "", row["profile"] or ""]).lower()
        if all(word in searchable for word in words):
            value = dict(row)
            value["profile"] = json.loads(value["profile"] or "{}")
            matches.append(value)
    print(json.dumps(matches, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
