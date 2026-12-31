"""运行 OceanSeek DataBridge 的 Daft 示例。"""

import argparse
import json
import os
import sys

os.environ.setdefault("DAFT_ANALYTICS_ENABLED", "0")
os.environ.setdefault("DAFT_PROGRESS_BAR", "0")

from oceanseek_daft import run


def main():
    parser = argparse.ArgumentParser(description="用 Daft 提取 OceanSeek 图文特征")
    parser.add_argument("--batch-size", type=int, default=32, help="每次查询或写入的最大行数")
    parser.add_argument("--category", help="仅处理此分类的图片，按原文精确匹配")
    parser.add_argument("--min-caption-length", type=int, default=0, help="只处理文字长度达到该值的记录")
    args = parser.parse_args()
    if args.batch_size < 1 or args.min_caption_length < 0:
        parser.error("批大小必须为正数，最小文字长度不能为负数")
    required = ("HOST", "PORT", "USER", "PASSWORD", "DATABASE")
    missing = ["OCEANSEEK_" + key for key in required if "OCEANSEEK_" + key not in os.environ]
    if missing:
        parser.error("缺少连接配置 " + ", ".join(missing))
    try:
        port = int(os.environ["OCEANSEEK_PORT"])
    except ValueError:
        parser.error("OCEANSEEK_PORT 必须为整数")
    if not 1 <= port <= 65535:
        parser.error("OCEANSEEK_PORT 超出合法端口范围")
    try:
        summary = run(**vars(args))
    except Exception as exc:
        # 原始数据库异常可能包含连接信息，命令行只返回错误类别。
        print(
            json.dumps(
                {
                    "engine": "daft",
                    "error": type(exc).__name__,
                    "hint": "检查数据库连接、源表与结果表、RGB PNG 格式和写入权限。",
                },
                ensure_ascii=False,
            ),
            file=sys.stderr,
        )
        return 1
    print(json.dumps(summary))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
