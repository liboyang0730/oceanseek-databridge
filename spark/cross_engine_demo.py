"""用同一份临时 SQLite 图文数据对照三个真实计算引擎的结果。"""

import argparse
import json
import os
import sqlite3
import subprocess
from contextlib import closing
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory

from PIL import Image

from demo import execute
from fixture_demo import SQLiteFixture, prepare

ROOT = Path(__file__).resolve().parents[1]

# 每个子项目使用自己的解释器，避免混装不同版本的 Arrow 和 NumPy。
RAY = """
import json, sys
from fixture_demo import SQLiteFixture
from demo import execute
print(json.dumps(execute(SQLiteFixture(sys.argv[1]), 4, 2, 2)))
"""
DAFT = """
import json, sys
from test_oceanseek_daft import LocalConnection, bridge
bridge.connect = lambda: LocalConnection(sys.argv[1])
print(json.dumps(bridge.run(batch_size=2)))
"""


def invoke(python, module, code, path):
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith("OCEANSEEK_")
    }
    env.update(DAFT_ANALYTICS_ENABLED="0", DAFT_PROGRESS_BAR="0")
    result = subprocess.run(
        [python.absolute(), "-c", code, path],
        cwd=ROOT / module,
        env=env,
        check=True,
        stdout=subprocess.PIPE,
        text=True,
    )
    return json.loads(result.stdout)


def prepare_inputs(path):
    prepare(path, simulated_peers=False)
    with closing(sqlite3.connect(path)) as db:
        db.execute("CREATE TABLE faults(id INTEGER PRIMARY KEY)")
        for (key,) in db.execute("SELECT asset_id FROM demo_assets").fetchall():
            # 不同面积和单个异色像素能检测通道顺序、均值和舍入错误。
            image = Image.new("RGB", (key + 2, key + 3), (2, 0, 6))
            image.putpixel((1, 1), (255, 123, 19))
            buf = BytesIO()
            image.save(buf, format="PNG")
            db.execute(
                "UPDATE demo_assets SET image_bytes=? WHERE asset_id=?",
                (buf.getvalue(), key),
            )
        db.commit()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--ray-python", type=Path, default=ROOT / "ray-data/.venv/bin/python"
    )
    parser.add_argument(
        "--daft-python", type=Path, default=ROOT / "daft/.venv/bin/python"
    )
    args = parser.parse_args()
    with TemporaryDirectory() as directory:
        path = str(Path(directory) / "triple.db")
        prepare_inputs(path)
        ray = invoke(args.ray_python, "ray-data", RAY, path)
        daft = invoke(args.daft_python, "daft", DAFT, path)
        spark = execute(SQLiteFixture(path), 4, 2, 2)
        with closing(sqlite3.connect(path)) as db:
            output = db.execute(
                "SELECT asset_id, width, height, feature, result FROM demo_results ORDER BY asset_id"
            ).fetchall()
        if len(output) != 36 or any(
            peer["match"] != 12 for peer in spark["cross_engine"].values()
        ):
            raise RuntimeError("三引擎回读记录数或匹配数不符合预期")
        for index in range(0, len(output), 3):
            variants = {
                (
                    key,
                    width,
                    height,
                    tuple(json.loads(vector)),
                    json.loads(result)["caption_length"],
                )
                for key, width, height, vector, result in output[index : index + 3]
            }
            if len(variants) != 1:
                raise RuntimeError(f"主键 {output[index][0]} 的处理结果不一致")
        report = {
            "backend": "SQLite fixture",
            "synthetic_peer_results": False,
            "compared_rows": len(output),
            "ray": ray,
            "daft": daft,
            "spark": spark,
        }
        print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
