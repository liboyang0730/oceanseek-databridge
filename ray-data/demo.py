"""OceanSeek DataBridge｜多模态数据桥 · Ray Data 全表演示。"""

import argparse
import json
import os
import sys
from contextlib import redirect_stdout

import ray

from bridge import OceanSeek, run


def execute(store, shards, workers, batch_size):
    os.environ.setdefault("RAY_USAGE_STATS_ENABLED", "0")
    with redirect_stdout(sys.stderr):
        ray.init(
            address="local",
            num_cpus=workers,
            include_dashboard=False,
            log_to_driver=False,
            logging_level="ERROR",
            _node_ip_address="127.0.0.1",
        )
        try:
            ray.data.DataContext.get_current().enable_progress_bars = False
            return run(store, shards, workers, batch_size)
        finally:
            ray.shutdown()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--shards", type=int, default=4, help="主键分片数")
    parser.add_argument("--workers", type=int, default=2, help="本地 Ray 可用 CPU 数")
    parser.add_argument(
        "--batch-size", type=int, default=32, help="每批处理的最大记录数"
    )
    args = parser.parse_args()
    if min(args.shards, args.workers, args.batch_size) < 1:
        parser.error("分片数、并发数和批大小必须为正整数")
    required = ("HOST", "PORT", "USER", "PASSWORD", "DATABASE")
    if any("OCEANSEEK_" + key not in os.environ for key in required):
        parser.error(
            "请配置 OCEANSEEK_HOST、OCEANSEEK_PORT、OCEANSEEK_USER、OCEANSEEK_PASSWORD 和 OCEANSEEK_DATABASE"
        )
    summary = execute(OceanSeek(), args.shards, args.workers, args.batch_size)
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
