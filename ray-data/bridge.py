"""OceanSeek DataBridge｜多模态数据桥 · Ray Data 读写适配器。"""

import base64
import json
import os
import time
from collections import Counter
from dataclasses import dataclass
from functools import partial
from io import BytesIO

import pyarrow as pa
import pymysql
import ray
from PIL import Image, ImageStat
from ray.data import Datasink, Datasource
from ray.data.block import BlockAccessor, BlockMetadata
from ray.data.datasource import ReadTask

BOUNDS = "SELECT MIN(asset_id), MAX(asset_id), COUNT(*) FROM demo_assets"
READ = """
SELECT asset_id, category, caption, image_bytes, metadata
FROM demo_assets WHERE asset_id BETWEEN %s AND %s ORDER BY asset_id
"""
WRITE = """
INSERT INTO demo_results (engine, asset_id, width, height, feature, result)
VALUES (%s, %s, %s, %s, %s, %s)
ON DUPLICATE KEY UPDATE width=VALUES(width), height=VALUES(height),
feature=VALUES(feature), result=VALUES(result)
"""
VERIFY = """
SELECT COUNT(*) FROM demo_results r INNER JOIN demo_assets a
ON a.asset_id = r.asset_id WHERE r.engine = %s
"""


class TemporaryWriteError(RuntimeError):
    """仅用于可安全重放的写事务。"""


def _connect():
    # 凭据只在建立连接的进程内读取，不作为 Ray 参数或闭包数据传输。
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
    """固定表名和固定写入引擎。实例不持有连接、密码或连接串。"""

    def scalar_row(self, sql, params=()):
        if sql not in (BOUNDS, VERIFY):
            raise ValueError("只允许查询源表边界与回读计数")
        try:
            with _connect() as db, db.cursor() as cur:
                cur.execute(sql, params)
                return cur.fetchone()
        except (pymysql.Error, OSError, KeyError, ValueError):
            pass
        raise RuntimeError("无法查询演示表，请核对连接环境、表结构和读取权限")

    def batches(self, low, high, size):
        try:
            with _connect() as db, db.cursor(pymysql.cursors.SSCursor) as cur:
                cur.execute(READ, (low, high))
                while rows := cur.fetchmany(size):
                    yield rows
            return
        except (pymysql.Error, OSError, KeyError, ValueError):
            pass
        raise RuntimeError("读取 demo_assets 失败，请核对连接和读取权限")

    def upsert(self, rows):
        if any(row[0] != "ray" for row in rows):
            raise ValueError("只允许写入 Ray 的结果")
        # 每批使用独立事务。未提交时关闭连接会回滚，提交回执丢失也能按主键重放。
        retry = False
        try:
            with _connect() as db, db.cursor() as cur:
                cur.executemany(WRITE, rows)
                db.commit()
            return
        except (pymysql.Error, OSError, KeyError, ValueError) as exc:
            retry = bool(exc.args and exc.args[0] in (1205, 1213, 2003, 2006, 2013))
        if retry:
            raise TemporaryWriteError("临时写入失败")
        raise RuntimeError("写入 demo_results 失败，请核对连接、向量列及写入权限")


@dataclass(frozen=True)
class Span:
    low: int
    high: int
    rows: int

    def split(self, count):
        if not self.rows:
            return []
        width = self.high - self.low + 1
        count = min(count, self.rows, width)
        # 闭区间覆盖最大 BIGINT，稀疏主键也不会在分片边界重复。
        return [
            (self.low + width * i // count, self.low + width * (i + 1) // count - 1)
            for i in range(count)
        ]


def _read_shard(store, index, low, high, size):
    for rows in store.batches(low, high, size):
        yield pa.table(
            {
                "asset_id": [r[0] for r in rows],
                "category": [r[1] for r in rows],
                "caption": [r[2] for r in rows],
                "image_bytes": [r[3] for r in rows],
                "metadata": [r[4] for r in rows],
                "shard": [index] * len(rows),
                "reader": [os.getpid()] * len(rows),
            }
        )


class OceanSeekDatasource(Datasource):
    def __init__(self, store, span, batch_size):
        super().__init__()
        self.store, self.span, self.batch_size = store, span, batch_size

    def estimate_inmemory_data_size(self):
        return None

    def get_read_tasks(self, parallelism, per_task_row_limit=None, data_context=None):
        return [
            ReadTask(
                partial(_read_shard, self.store, index, low, high, self.batch_size),
                BlockMetadata(num_rows=None, size_bytes=None, exec_stats=None),
                per_task_row_limit=per_task_row_limit,
            )
            for index, (low, high) in enumerate(self.span.split(parallelism))
        ]


def transform(batch):
    """逐张解码，仅发送小尺寸预览与特征到写任务。"""
    results = []
    for row in batch.to_pylist():
        data = json.loads(row["metadata"])
        with Image.open(BytesIO(row["image_bytes"]), formats=["PNG"]) as src:
            image = src.convert("RGB")
        width, height = image.size
        feature = [round(v, 4) for v in ImageStat.Stat(image).mean]
        image.thumbnail((64, 64), Image.Resampling.LANCZOS)
        output = BytesIO()
        image.save(output, format="PNG")
        result = {
            "category": row["category"],
            "caption_length": len(row["caption"]),
            "metadata_keys": sorted(data) if isinstance(data, dict) else [],
            "thumbnail_png_base64": base64.b64encode(output.getvalue()).decode("ascii"),
        }
        results.append(
            {
                "asset_id": row["asset_id"],
                "width": width,
                "height": height,
                "feature": json.dumps(feature, separators=(",", ":")),
                "result": json.dumps(result, ensure_ascii=False, sort_keys=True),
                "shard": row["shard"],
                "reader": row["reader"],
                "mapper": os.getpid(),
            }
        )
    return pa.Table.from_pylist(results)


def _write_batch(store, rows):
    for attempt in range(3):
        try:
            store.upsert(rows)
            return attempt
        except TemporaryWriteError:
            if attempt == 2:
                raise
            time.sleep(0.2 * 2**attempt)


class OceanSeekDatasink(Datasink):
    def __init__(self, store, batch_size):
        self.store, self.batch_size = store, batch_size
        self.reports = []

    def write(self, blocks, ctx):
        counts = Counter()
        readers, mappers = set(), set()
        written = retries = 0
        for block in blocks:
            table = BlockAccessor.for_block(block).to_arrow()
            for batch in table.to_batches(max_chunksize=self.batch_size):
                items = batch.to_pylist()
                counts.update(r["shard"] for r in items)
                readers.update(r["reader"] for r in items)
                mappers.update(r["mapper"] for r in items)
                # 写入值由适配器生成，输入记录无法覆盖其他 engine 的结果。
                rows = [
                    (
                        "ray",
                        r["asset_id"],
                        r["width"],
                        r["height"],
                        r["feature"],
                        r["result"],
                    )
                    for r in items
                ]
                retries += _write_batch(self.store, rows)
                written += len(rows)
        return {
            "counts": dict(counts),
            "readers": sorted(readers),
            "mappers": sorted(mappers),
            "writer": os.getpid(),
            "written": written,
            "retries": retries,
        }

    def on_write_complete(self, write_result):
        self.reports = write_result.write_returns


def run(store, shards=4, workers=2, batch_size=32):
    """由驱动进程只查边界与计数，图片不经过驱动进程。"""
    if min(shards, workers, batch_size) < 1:
        raise ValueError("分片数、并发数、批大小必须大于 0")
    span = Span(*store.scalar_row(BOUNDS))
    ranges = span.split(shards)
    sink = OceanSeekDatasink(store, batch_size)
    if ranges:
        source = OceanSeekDatasource(store, span, batch_size)
        dataset = ray.data.read_datasource(
            source, override_num_blocks=len(ranges), concurrency=workers
        )
        mapped = dataset.map_batches(
            transform,
            batch_format="pyarrow",
            batch_size=batch_size,
            udf_modifying_row_count=False,
        )
        mapped.write_datasink(sink, concurrency=workers)
    counts = Counter()
    for report in sink.reports:
        counts.update(report["counts"])
    read = sum(counts.values())
    written = sum(r["written"] for r in sink.reports)
    (verified,) = store.scalar_row(VERIFY, ("ray",))
    if not span.rows == read == written == verified:
        raise RuntimeError(
            "源表行数、实际处理数、写入数或回读键数不一致，请检查运行期间的源表变更"
        )
    return {
        "engine": "ray",
        "ray_version": ray.__version__,
        "read_count": read,
        "written_count": written,
        "verified_count": verified,
        "shards": [
            {"id": i, "low": lo, "high": hi, "rows": counts[i]}
            for i, (lo, hi) in enumerate(ranges)
        ],
        "workers_limit": workers,
        "reader_processes": len({pid for r in sink.reports for pid in r["readers"]}),
        "mapper_processes": len({pid for r in sink.reports for pid in r["mappers"]}),
        "writer_processes": len({r["writer"] for r in sink.reports}),
        "write_tasks": len(sink.reports),
        "write_retries": sum(r["retries"] for r in sink.reports),
    }
