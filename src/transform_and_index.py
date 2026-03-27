#!/usr/bin/env python3
"""Transform HackerNews raw JSON files and index into Elasticsearch.

Usage:
  python src/transform_and_index.py --raw_dir data/raw --es_host http://localhost:9200 --index hackernews

Requires: elasticsearch (install into your venv: `pip install elasticsearch`)
"""
from __future__ import annotations

import argparse
import json
import os
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List

from elasticsearch import Elasticsearch, helpers


def iter_raw_files(raw_dir: str) -> Iterable[str]:
    for fname in os.listdir(raw_dir):
        if fname.endswith(".json"):
            yield os.path.join(raw_dir, fname)


def transform_item(raw: Dict[str, Any]) -> Dict[str, Any]:
    # Required output fields: id, title, url, score, timestamp (ISO 8601)
    id_ = raw.get("id")
    title = raw.get("title") or raw.get("text") or ""
    url = raw.get("url") or ""
    score = raw.get("score") or 0
    ts = None
    if "time" in raw and raw["time"] is not None:
        try:
            ts = datetime.fromtimestamp(int(raw["time"]), tz=timezone.utc).isoformat()
        except Exception:
            ts = None

    if ts is None:
        # fallback: use current time in UTC
        ts = datetime.now(tz=timezone.utc).isoformat()

    return {
        "id": id_,
        "title": title,
        "url": url,
        "score": score,
        "timestamp": ts,
    }


def load_raw_items(raw_dir: str) -> List[Dict[str, Any]]:
    items: List[Dict[str, Any]] = []
    for path in iter_raw_files(raw_dir):
        try:
            with open(path, "r", encoding="utf-8") as fh:
                raw = json.load(fh)
        except Exception as e:
            print(f"Skipping {path}: failed to read/parse JSON: {e}")
            continue

        transformed = transform_item(raw)
        if transformed.get("id") is None:
            print(f"Skipping {path}: missing id")
            continue
        items.append(transformed)

    return items


def es_bulk_index(es: Elasticsearch, index: str, docs: List[Dict[str, Any]], chunk_size: int = 500) -> None:
    def gen_actions() -> Iterable[Dict[str, Any]]:
        for doc in docs:
            yield {
                "_index": index,
                "_id": int(doc["id"]),
                "_source": doc,
            }

    success, failed = helpers.bulk(es, gen_actions(), chunk_size=chunk_size, refresh=True, stats_only=False)
    print(f"Bulk index completed: success={success}")


def main() -> None:
    p = argparse.ArgumentParser(description="Transform raw HackerNews JSON and index into Elasticsearch")
    p.add_argument("--raw_dir", type=str, default="data/raw", help="Directory with raw JSON files")
    p.add_argument("--es_host", type=str, default="http://localhost:9200", help="Elasticsearch host URL")
    p.add_argument("--index", type=str, default="hackernews", help="Elasticsearch index name")
    p.add_argument("--chunk", type=int, default=500, help="Bulk chunk size")
    p.add_argument("--dry_run", action="store_true", help="Only transform and print summary, do not index")
    args = p.parse_args()

    docs = load_raw_items(args.raw_dir)
    print(f"Transformed {len(docs)} documents from {args.raw_dir}")

    if args.dry_run:
        # show a sample
        for d in docs[:5]:
            print(json.dumps(d, ensure_ascii=False))
        return

    es = Elasticsearch([args.es_host])
    # simple health check
    try:
        if not es.ping():
            print(f"Unable to reach Elasticsearch at {args.es_host}")
            return
    except Exception as e:
        print(f"Elasticsearch ping failed: {e}")
        return

    # Ensure index exists - user may create mapping beforehand
    if not es.indices.exists(index=args.index):
        print(f"Index '{args.index}' does not exist. Creating with default settings.")
        es.indices.create(index=args.index)

    es_bulk_index(es, args.index, docs, chunk_size=args.chunk)


if __name__ == "__main__":
    main()
