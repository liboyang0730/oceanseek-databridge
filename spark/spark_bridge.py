"""OceanSeek DataBridge｜多模态数据桥 · Spark 分区加工与逐键核验。"""

import json
import math
import os
import time
from collections import Counter
from functools import partial
from io import BytesIO
from typing import NamedTuple

import pymysql
from PIL import Image, ImageStat

BOUNDS = "SELECT MIN(asset_id), MAX(asset_id), COUNT(*) FROM demo_assets"
PAGE = """
SELECT asset_id, category, caption, image_bytes, metadata FROM demo_assets
WHERE asset_id BETWEEN %s AND %s ORDER BY asset_id LIMIT %s
"""
UPSERT = """
INSERT INTO demo_results (engine, asset_id, width, height, feature, result)
VALUES (%s, %s, %s, %s, %s, %s)
ON DUPLICATE KEY UPDATE width=VALUES(width), height=VALUES(height),
feature=VALUES(feature), result=VALUES(result)
"""
COMPARE = """
SELECT engine, asset_id, width, height, {measurement} FROM demo_results
WHERE engine IN ('spark', 'ray', 'daft') AND asset_id IN ({keys})
"""


class Distance(NamedTuple):
    value: float | None


def _connect():
    # 仅在实际访问数据库的进程中读取环境变量，任务参数中没有连接配置。
    return pymysql.connect(
        host=os.environ["OCEANSEEK_HOST"],
        port=int(os.environ["OCEANSEEK_PORT"]),
        user=os.environ["OCEANSEEK_USER"],
        password=os.environ["OCEANSEEK_PASSWORD"],
        database=os.environ["OCEANSEEK_DATABASE"],
        charset="utf8mb4",
        connect_timeout=10,
        read_timeout=60,
        write_timeout=60,
        autocommit=False,
    )


class OceanSeek:
    def bounds(self):
        try:
            with _connect() as db, db.cursor() as cur:
                cur.execute(BOUNDS)
                return cur.fetchone()
        except (pymysql.Error, KeyError, OSError, ValueError):
            pass
        raise RuntimeError("无法查询 demo_assets，请核对环境变量、表结构和读取权限")

    def batches(self, low, high, batch_size):
        try:
            with _connect() as db, db.cursor() as cur:
                while low <= high:
                    cur.execute(PAGE, (low, high, batch_size))
                    rows = cur.fetchall()
                    if not rows:
                        return
                    low = rows[-1][0] + 1
                    yield rows
            return
        except (pymysql.Error, KeyError, OSError, ValueError):
            pass
        raise RuntimeError("读取 demo_assets 失败")

    def write_and_check(self, rows):
        keys = tuple(row[0] for row in rows)
        # 向量文本回显可能只有六位有效数字。按主键在库内对照未截断的期望向量。
        cases = " ".join(["WHEN %s THEN L2_DISTANCE(feature, %s)"] * len(rows))
        query = COMPARE.format(
            measurement=f"CASE asset_id {cases} END", keys=", ".join(["%s"] * len(keys))
        )
        params = tuple(value for row in rows for value in (row[0], row[3])) + keys
        for attempt in range(3):
            try:
                with _connect() as db, db.cursor() as cur:
                    # 全部使用占位符才能触发 PyMySQL 的批量写入路径。
                    cur.executemany(UPSERT, [("spark", *row) for row in rows])
                    db.commit()
                    cur.execute(query, params)
                    return [
                        (engine, key, w, h, Distance(distance))
                        for engine, key, w, h, distance in cur.fetchall()
                    ], attempt
            except (pymysql.Error, KeyError, OSError, ValueError) as exc:
                if (
                    not exc.args
                    or exc.args[0] not in (1205, 1213, 2003, 2006, 2013)
                    or attempt == 2
                ):
                    break
                time.sleep(0.2 * 2**attempt)
        raise RuntimeError("写入或回读 demo_results 失败，请检查表结构与读写权限")


def ranges(low, high, count, shards):
    if not count:
        return []
    width = high - low + 1
    n = min(count, width, shards)
    return [(i, low + width * i // n, low + width * (i + 1) // n - 1) for i in range(n)]


def process(asset):
    asset_id, category, caption, raw, metadata = asset
    with Image.open(BytesIO(raw), formats=["PNG"]) as src:
        image = src.convert("RGB")
    rgb = [round(value, 4) for value in ImageStat.Stat(image).mean]
    meta = json.loads(metadata)
    result = {
        "category": category,
        "caption_length": len(caption),
        "metadata_keys": sorted(meta) if isinstance(meta, dict) else [],
    }
    return (
        asset_id,
        image.width,
        image.height,
        json.dumps(rgb, separators=(",", ":")),
        json.dumps(result, ensure_ascii=False, sort_keys=True),
    )


def check(expected, actual):
    if actual is None:
        return "missing"
    width, height, feature = actual
    if (width, height) != expected[1:3]:
        return "mismatch"
    if isinstance(feature, Distance):
        return "match" if feature.value == 0 else "mismatch"
    try:
        vector = json.loads(feature) if isinstance(feature, (str, bytes)) else feature
        rgb = json.loads(expected[3])
        # 离线 SQLite 用文本保存向量，保留逐通道比较。
        if len(vector) == 3 and all(
            math.isclose(float(v), want, rel_tol=0, abs_tol=0.00002)
            for v, want in zip(vector, rgb)
        ):
            return "match"
    except (TypeError, ValueError):
        pass
    return "mismatch"


def process_partition(parts, *, store, batch_size):
    for shard, low, high in parts:
        for batch in store.batches(low, high, batch_size):
            prepared = [process(asset) for asset in batch]
            records, retries = store.write_and_check(prepared)
            found = {
                (engine, key): (w, h, vector) for engine, key, w, h, vector in records
            }
            for i, row in enumerate(prepared):
                key, width, height, vector, meta = row
                if check(row, found.get(("spark", key))) != "match":
                    raise RuntimeError(f"Spark 写入回读不一致，asset_id={key}")
                result = json.loads(meta)
                yield (
                    shard,
                    os.getpid(),
                    key,
                    result["category"],
                    result["caption_length"],
                    width * height,
                    *json.loads(vector),
                    check(row, found.get(("ray", key))),
                    check(row, found.get(("daft", key))),
                    retries if i == 0 else 0,
                )


def run(spark, store, shards=4, workers=2, batch_size=32):
    from pyspark.sql import functions as F

    low, high, expected = store.bounds()
    partitions = ranges(low, high, expected, shards)
    # 每个分区仅接收一个主键范围，原图和文本在该分区内完成加工与写回。
    descriptors = spark.sparkContext.parallelize(partitions, len(partitions) or 1)
    facts = descriptors.mapPartitions(
        partial(process_partition, store=store, batch_size=batch_size)
    )
    schema = (
        "shard INT, worker INT, asset_id BIGINT, category STRING, chars INT, pixels BIGINT, "
        "red DOUBLE, green DOUBLE, blue DOUBLE, ray STRING, daft STRING, retries INT"
    )
    frame = spark.createDataFrame(facts, schema).cache()
    try:
        categories = (
            frame.groupBy("category")
            .agg(
                F.count("*").alias("assets"),
                F.sum("pixels").alias("pixels"),
                F.sum("chars").alias("caption_chars"),
                *(
                    F.round(F.avg(channel), 4).alias("mean_" + channel)
                    for channel in ("red", "green", "blue")
                ),
            )
            .orderBy("category")
            .collect()
        )
        stats = (
            frame.groupBy("shard", "worker", "ray", "daft")
            .agg(F.count("*").alias("rows"), F.sum("retries").alias("retries"))
            .collect()
        )
        distinct = frame.select("asset_id").distinct().count()
    finally:
        frame.unpersist()
    totals = Counter()
    checks = {
        engine: {"match": 0, "missing": 0, "mismatch": 0} for engine in ("ray", "daft")
    }
    for item in stats:
        totals[item.shard] += item.rows
        for engine in checks:
            checks[engine][item[engine]] += item.rows
    if not expected == sum(totals.values()) == distinct:
        raise RuntimeError("源表行数、已处理行数和回读唯一键数不一致")
    return {
        "engine": "spark",
        "spark_version": spark.version,
        "read_count": sum(totals.values()),
        "written_count": distinct,
        "verified_count": distinct,
        "workers_limit": workers,
        "worker_processes": len({s.worker for s in stats}),
        "shards": [
            {"id": i, "low": lo, "high": hi, "rows": totals[i]}
            for i, lo, hi in partitions
        ],
        "write_retries": sum(s.retries for s in stats),
        "categories": [r.asDict() for r in categories],
        "cross_engine": checks,
    }
