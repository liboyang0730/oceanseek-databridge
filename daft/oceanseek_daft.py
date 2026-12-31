"""OceanSeek DataBridge｜多模态数据桥 · Daft 读写与图文处理。"""

import asyncio
import json
import os
import time
from dataclasses import dataclass

import daft
import numpy as np
import pymysql
from daft import DataType, col
from daft.functions import decode_image, image_height, image_to_tensor, image_width, jq, length
from daft.io import DataSink, DataSource, DataSourceTask
from daft.io.sink import WriteResult
from daft.recordbatch import MicroPartition, RecordBatch
from daft.schema import Schema

ASSETS = Schema.from_pydict(
    {
        "asset_id": DataType.int64(),
        "category": DataType.string(),
        "caption": DataType.string(),
        "image_bytes": DataType.binary(),
        "metadata": DataType.string(),
    }
)
PAGE = """
SELECT asset_id, category, caption, image_bytes, metadata
FROM demo_assets
WHERE asset_id > %s AND asset_id <= %s
ORDER BY asset_id LIMIT %s
"""
UPSERT = """
INSERT INTO demo_results (engine, asset_id, width, height, feature, result)
VALUES (%s, %s, %s, %s, %s, %s)
ON DUPLICATE KEY UPDATE width=VALUES(width), height=VALUES(height),
feature=VALUES(feature), result=VALUES(result)
"""
TRANSIENT = {1205, 1213, 2003, 2006, 2013}


def connect():
    # 连接在实际读写时创建。任务对象不保存账号、密码或数据库连接。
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


def execute(sql, params=(), *, write=False):
    """每次重试使用全新连接，失败时关闭连接，未提交的事务由数据库回滚。"""
    for attempt in range(3):
        try:
            with connect() as db, db.cursor() as cursor:
                if write:
                    cursor.executemany(sql, params)
                    db.commit()
                    return attempt
                cursor.execute(sql, params)
                return cursor.fetchall()
        except pymysql.Error as exc:
            if attempt == 2 or not exc.args or exc.args[0] not in TRANSIENT:
                break
            time.sleep(0.1 * 2**attempt)
    raise RuntimeError("写入 demo_results 失败" if write else "读取 demo_assets 失败")


@dataclass
class AssetScan(DataSourceTask):
    upper: int
    expected: int
    batch_size: int

    @property
    def schema(self):
        return ASSETS

    async def read(self):
        after = seen = 0
        while after < self.upper:
            rows = await asyncio.to_thread(execute, PAGE, (after, self.upper, self.batch_size))
            if not rows:
                break
            after = rows[-1][0]
            seen += len(rows)
            columns = {name: [row[i] for row in rows] for i, name in enumerate(self.schema.column_names())}
            # 部分兼容协议客户端把 JSON 返回为 UTF-8 字节。
            columns["metadata"] = [
                value.decode("utf-8") if isinstance(value, bytes) else value for value in columns["metadata"]
            ]
            yield RecordBatch.from_pydict(columns)
        if seen != self.expected:
            raise RuntimeError("读取期间源表记录数发生变化，请在数据稳定后重跑")


@dataclass
class OceanSeekSource(DataSource):
    scan: AssetScan

    @property
    def name(self):
        return "OceanSeek demo_assets"

    @property
    def schema(self):
        return ASSETS

    async def get_tasks(self, pushdowns):
        yield self.scan


@daft.func(return_dtype=DataType.list(DataType.float64()))
def mean_rgb(pixels):
    # 按原始图像的高、宽两个维度求均值，逐通道保留四位小数。
    return [round(float(value), 4) for value in np.mean(pixels, axis=(0, 1), dtype=np.float64)]


def transform(frame, category=None, min_caption_length=0):
    if category is not None:
        frame = frame.where(col("category") == category)
    frame = frame.with_column("caption_length", length(col("caption")))
    if min_caption_length:
        frame = frame.where(col("caption_length") >= min_caption_length)
    # 在解码之前按条件筛选，避免处理不需要的图片。
    frame = frame.with_column("rgb", decode_image(col("image_bytes"), mode="RGB", on_error="raise"))
    return frame.select(
        "asset_id",
        "category",
        "caption_length",
        jq(
            col("metadata"), 'if type == "object" then (.source // "demo_assets") else "demo_assets" end'
        ).alias("source"),
        image_width(col("rgb")).alias("width"),
        image_height(col("rgb")).alias("height"),
        mean_rgb(image_to_tensor(col("rgb"))).alias("feature"),
    )


def parameters(row):
    feature = "[" + ",".join(f"{v:.4f}" for v in row["feature"]) + "]"
    result = {
        "category": row["category"],
        "caption_length": row["caption_length"],
        "source": json.loads(row["source"]),
    }
    return (
        "daft",
        row["asset_id"],
        row["width"],
        row["height"],
        feature,
        json.dumps(result, ensure_ascii=False, sort_keys=True),
    )


@dataclass
class OceanSeekSink(DataSink[int]):
    batch_size: int

    def name(self):
        return "OceanSeek demo_results"

    def schema(self):
        return Schema.from_pydict({"written_count": DataType.int64(), "write_retries": DataType.int64()})

    def write(self, micropartitions):
        for part in micropartitions:
            # 写入计数按已提交的输入行计算，重复更新可能返回 0 或 2 个受影响行。
            rows = part.to_pylist()
            for index in range(0, len(rows), self.batch_size):
                values = [parameters(row) for row in rows[index : index + self.batch_size]]
                retries = execute(UPSERT, values, write=True)
                payload = sum(len(row[4]) + len(row[5].encode("utf-8")) for row in values)
                yield WriteResult(result=retries, bytes_written=payload, rows_written=len(values))

    def finalize(self, write_results):
        return MicroPartition.from_pydict(
            {
                "written_count": [sum(report.rows_written for report in write_results)],
                "write_retries": [sum(report.result for report in write_results)],
            }
        )


def run(batch_size=32, category=None, min_caption_length=0):
    if batch_size < 1 or min_caption_length < 0:
        raise ValueError("批大小必须为正数，最小文字长度不能为负数")
    # 入口只查一次边界。跟随主键翻页，不依赖主键连续，也不追赶运行中新追加的记录。
    ((upper, count),) = execute("SELECT MAX(asset_id), COUNT(*) FROM demo_assets")
    summary = {"engine": "daft", "read_count": count, "written_count": 0, "write_retries": 0}
    if count:
        source = OceanSeekSource(AssetScan(upper, count, batch_size))
        frame = transform(source.read(), category, min_caption_length)
        summary.update(frame.write_sink(OceanSeekSink(batch_size)).to_pylist()[0])
        if category is None and not min_caption_length and summary["written_count"] != count:
            raise RuntimeError("源表与写入的行数不一致，请检查输入数据")
    return summary
