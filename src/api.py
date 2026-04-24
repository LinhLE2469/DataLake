from datetime import datetime
import os
import glob
import json

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel

import boto3
import mysql.connector
from pymongo import MongoClient

app = FastAPI(title="Data Lake API Gateway")


class HealthResponse(BaseModel):
    api_status: bool
    timestamp: str
    connections: dict


def check_s3():
    bucket = os.getenv("AWS_S3_BUCKET")
    try:
        client = boto3.client("s3")
        if bucket:
            client.head_bucket(Bucket=bucket)
        else:
            client.list_buckets()
        return {"s3": {"ok": True}}
    except Exception as e:
        return {"s3": {"ok": False, "error": str(e)}}


def check_mysql():
    host = os.getenv("MYSQL_HOST")
    user = os.getenv("MYSQL_USER")
    pwd = os.getenv("MYSQL_PASSWORD")
    db = os.getenv("MYSQL_DB")
    if not host:
        return {"mysql": {"ok": False, "error": "MYSQL_HOST not set"}}
    try:
        conn = mysql.connector.connect(host=host, user=user or "", password=pwd or "", database=db or None)
        conn.close()
        return {"mysql": {"ok": True}}
    except Exception as e:
        return {"mysql": {"ok": False, "error": str(e)}}


def check_mongo():
    uri = os.getenv("MONGO_URI")
    try:
        if not uri:
            return {"mongodb": {"ok": False, "error": "MONGO_URI not set"}}
        client = MongoClient(uri, serverSelectionTimeoutMS=3000)
        client.server_info()
        return {"mongodb": {"ok": True}}
    except Exception as e:
        return {"mongodb": {"ok": False, "error": str(e)}}


@app.get("/health", response_model=HealthResponse)
async def health():
    now = datetime.utcnow().isoformat() + "Z"
    s3 = check_s3()
    mysql = check_mysql()
    mongo = check_mongo()
    connections = {**s3, **mysql, **mongo}
    return {"api_status": True, "timestamp": now, "connections": connections}


def _read_local_raw(limit: int = 10):
    files = sorted(glob.glob(os.path.join("data", "raw", "*.json")))
    results = []
    for path in files[:limit]:
        try:
            with open(path, "r", encoding="utf-8") as fh:
                results.append(json.load(fh))
        except Exception:
            try:
                with open(path, "r", encoding="utf-8") as fh:
                    results.append(json.loads(fh.read()))
            except Exception:
                results.append({"path": path, "error": "could not parse"})
    return results


@app.get("/raw/")
async def raw(limit: int = Query(10, ge=1, le=100)):
    bucket = os.getenv("AWS_S3_BUCKET")
    if bucket:
        try:
            s3 = boto3.client("s3")
            objs = s3.list_objects_v2(Bucket=bucket, MaxKeys=limit)
            items = []
            for o in objs.get("Contents", []):
                key = o["Key"]
                resp = s3.get_object(Bucket=bucket, Key=key)
                body = resp["Body"].read()
                try:
                    items.append(json.loads(body))
                except Exception:
                    items.append({"key": key, "raw": body.decode("utf-8", errors="ignore")})
            return {"source": "s3", "items": items}
        except Exception as e:
            # fall back to local data
            return {"source": "local-fallback", "items": _read_local_raw(limit), "error": str(e)}
    else:
        return {"source": "local", "items": _read_local_raw(limit)}


@app.get("/staging/")
async def staging(table: str | None = None, limit: int = Query(50, ge=1, le=1000)):
    host = os.getenv("MYSQL_HOST")
    if not host:
        raise HTTPException(status_code=400, detail="MYSQL_HOST not configured")
    user = os.getenv("MYSQL_USER") or ""
    pwd = os.getenv("MYSQL_PASSWORD") or ""
    db = os.getenv("MYSQL_DB") or None
    try:
        conn = mysql.connector.connect(host=host, user=user, password=pwd, database=db)
        cur = conn.cursor(dictionary=True)
        if not table:
            cur.execute("SHOW TABLES")
            tables = [list(r.values())[0] for r in cur.fetchall()]
            conn.close()
            return {"tables": tables}
        q = f"SELECT * FROM `{table}` LIMIT %s"
        cur.execute(q, (limit,))
        rows = cur.fetchall()
        conn.close()
        return {"table": table, "rows": rows}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/curated/")
async def curated(collection: str | None = None, limit: int = Query(50, ge=1, le=1000)):
    uri = os.getenv("MONGO_URI")
    if not uri:
        # local fallback: try to read data/curated/*.json
        files = sorted(glob.glob(os.path.join("data", "curated", "*.json")))
        docs = []
        for p in files[:limit]:
            try:
                with open(p, "r", encoding="utf-8") as fh:
                    docs.append(json.load(fh))
            except Exception:
                docs.append({"path": p, "error": "could not parse"})
        return {"source": "local", "documents": docs}
    try:
        client = MongoClient(uri, serverSelectionTimeoutMS=3000)
        db_name = os.getenv("MONGO_DB") or client.get_default_database().name
        db = client[db_name]
        if not collection:
            return {"collections": db.list_collection_names()}
        docs = list(db[collection].find().limit(limit))
        # convert ObjectId and non-serializable fields
        for d in docs:
            if "_id" in d:
                d["_id"] = str(d["_id"])
        return {"collection": collection, "documents": docs}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
