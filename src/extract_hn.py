#!/usr/bin/env python3
"""Fetch top HackerNews stories and save each item as JSON files.

Usage:
  python src/extract_hn.py --num 50 --outdir data/raw

Requires: requests (install into your venv)
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from typing import Any

import requests


BASE = "https://hacker-news.firebaseio.com"
TOP_ENDPOINT = "/v0/topstories.json"
ITEM_ENDPOINT = "/v0/item/{id}.json"


def fetch_json(session: requests.Session, url: str) -> Any:
    r = session.get(url, timeout=10)
    r.raise_for_status()
    return r.json()


def main() -> None:
    p = argparse.ArgumentParser(description="Extract top HackerNews items to JSON files")
    p.add_argument("-n", "--num", type=int, default=50, help="Number of top stories to fetch")
    p.add_argument("--outdir", type=str, default="data/raw", help="Output directory for raw JSON files")
    p.add_argument("--sleep", type=float, default=0.5, help="Seconds to sleep between item requests")
    args = p.parse_args()

    os.makedirs(args.outdir, exist_ok=True)

    sess = requests.Session()
    try:
        top = fetch_json(sess, BASE + TOP_ENDPOINT)
    except Exception as e:
        print(f"Failed to fetch top stories: {e}", file=sys.stderr)
        sys.exit(2)

    if not isinstance(top, list):
        print("Unexpected response for top stories", file=sys.stderr)
        sys.exit(3)

    ids = top[: args.num]
    total = len(ids)
    for idx, id_ in enumerate(ids, start=1):
        try:
            item = fetch_json(sess, BASE + ITEM_ENDPOINT.format(id=id_))
        except Exception as e:
            print(f"[{idx}/{total}] Failed to fetch item {id_}: {e}", file=sys.stderr)
            continue

        out_path = os.path.join(args.outdir, f"{id_}.json")
        try:
            with open(out_path, "w", encoding="utf-8") as fh:
                json.dump(item, fh, ensure_ascii=False, indent=2)
        except OSError as e:
            print(f"[{idx}/{total}] Failed to write {out_path}: {e}", file=sys.stderr)
            continue

        print(f"[{idx}/{total}] Saved {out_path}")
        time.sleep(args.sleep)

    print("Finished.")


if __name__ == "__main__":
    main()
