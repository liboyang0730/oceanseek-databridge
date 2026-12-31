"""OceanSeek DataBridge｜多模态数据桥 · Spark 全表演示。"""

import argparse
import json
import os
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from spark_bridge import OceanSeek, run


def execute(store, shards=4, workers=2, batch_size=32):
    from pyspark.sql import SparkSession

    if min(shards, workers, batch_size) < 1:
        raise ValueError("分片数、并发数和批大小必须为正整数")
    if not os.environ.get("JAVA_HOME"):
        try:
            from jdk4py import JAVA_HOME
        except ImportError:
            pass
        else:
            os.environ["JAVA_HOME"] = str(JAVA_HOME)
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
    with TemporaryDirectory() as directory:
        spark = (
            SparkSession.builder.master(f"local[{workers}]")
            .appName("OceanSeek DataBridge")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.ui.enabled", "false")
            .config("spark.ui.showConsoleProgress", "false")
            .config("spark.sql.warehouse.dir", directory)
            .config("spark.sql.shuffle.partitions", str(workers))
            .config(
                "spark.redaction.regex",
                "(?i)secret|password|token|access[.]?key|OCEANSEEK_",
            )
            .getOrCreate()
        )
        try:
            spark.sparkContext.setLogLevel("ERROR")
            spark.sparkContext.addPyFile(
                str(Path(__file__).with_name("spark_bridge.py").resolve())
            )
            return run(spark, store, shards, workers, batch_size)
        finally:
            spark.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--shards", type=int, default=4, help="主键分片数")
    parser.add_argument("--workers", type=int, default=2, help="本地 Spark 并发数")
    parser.add_argument("--batch-size", type=int, default=32, help="每次读写的最大行数")
    args = parser.parse_args()
    required = ("HOST", "PORT", "USER", "PASSWORD", "DATABASE")
    if any("OCEANSEEK_" + key not in os.environ for key in required):
        parser.error(
            "请配置 OCEANSEEK_HOST、OCEANSEEK_PORT、OCEANSEEK_USER、OCEANSEEK_PASSWORD 和 OCEANSEEK_DATABASE"
        )
    summary = execute(OceanSeek(), args.shards, args.workers, args.batch_size)
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
