#!/usr/bin/env python3
"""Report unusually high item and pallet values for a publication batch."""

import argparse
import os
from pathlib import Path

import mysql.connector
from dotenv import load_dotenv


ROOT = Path(__file__).resolve().parents[2]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--codes", required=True)
    parser.add_argument("--item-threshold", type=float, default=500)
    parser.add_argument("--pallet-threshold", type=float, default=5000)
    args = parser.parse_args()
    codes = [code.strip().upper() for code in args.codes.split(",") if code.strip()]
    placeholders = ",".join(["%s"] * len(codes))

    load_dotenv(ROOT / ".env")
    connection = mysql.connector.connect(
        host=os.environ["DB_HOST"],
        user=os.environ["DB_USER"],
        password=os.environ["DB_PASSWORD"],
        database=os.environ.get("DB_NAME", "bestcash"),
    )
    cursor = connection.cursor(dictionary=True)
    cursor.execute(
        f"SELECT box_code,asin,pvp_ud,quantity FROM box_items "
        f"WHERE box_code IN ({placeholders}) AND pvp_ud>%s ORDER BY pvp_ud DESC",
        (*codes, args.item_threshold),
    )
    items = cursor.fetchall()
    cursor.execute(
        f"SELECT code,name,category,status,show_pallet,units,pvp_total,precio_final,reservado_para "
        f"FROM boxes WHERE code IN ({placeholders}) AND precio_final>%s ORDER BY precio_final DESC",
        (*codes, args.pallet_threshold),
    )
    pallets = cursor.fetchall()
    cursor.close()
    connection.close()

    print(f"item_outliers={len(items)}")
    for row in items:
        print("ITEM", row)
    print(f"pallet_outliers={len(pallets)}")
    for row in pallets:
        print("PALLET", row)


if __name__ == "__main__":
    main()
