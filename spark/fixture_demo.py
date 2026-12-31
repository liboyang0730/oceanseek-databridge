"""真实 Spark 执行数据加工与聚合，临时 SQLite 模拟 OceanSeek 读写。"""

import json
import sqlite3
from contextlib import closing
from dataclasses import dataclass
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory

from PIL import Image

from demo import execute
from spark_bridge import BOUNDS, COMPARE, PAGE


@dataclass(frozen=True)
class SQLiteFixture:
    path: str

    def bounds(self):
        with closing(sqlite3.connect(self.path)) as db:
            return db.execute(BOUNDS).fetchone()

    def batches(self, low, high, batch_size):
        with closing(sqlite3.connect(self.path)) as db:
            while low <= high:
                page = db.execute(
                    PAGE.replace("%s", "?"), (low, high, batch_size)
                ).fetchall()
                if not page:
                    break
                low = page[-1][0] + 1
                yield page

    def write_and_check(self, rows):
        with closing(sqlite3.connect(self.path)) as db:
            db.executemany(
                """
                INSERT INTO demo_results VALUES ('spark', ?, ?, ?, ?, ?)
                ON CONFLICT(engine, asset_id) DO UPDATE SET width=excluded.width,
                height=excluded.height,feature=excluded.feature,result=excluded.result
            """,
                rows,
            )
            db.commit()
            keys = tuple(row[0] for row in rows)
            sql = COMPARE.format(
                measurement="feature", keys=", ".join(["?"] * len(keys))
            )
            return db.execute(sql, keys).fetchall(), 0


def prepare(path, simulated_peers=True):
    with closing(sqlite3.connect(path)) as db:
        db.executescript("""
            CREATE TABLE demo_assets (asset_id INTEGER PRIMARY KEY, category TEXT,
                caption TEXT, image_bytes BLOB, metadata TEXT);
            CREATE TABLE demo_results (engine TEXT, asset_id INTEGER, width INTEGER,
                height INTEGER, feature TEXT, result TEXT, PRIMARY KEY(engine, asset_id));
        """)
        for key in (1, 2, 5, 8, 14, 19, 20, 30, 32, 40, 41, 48):
            buf = BytesIO()
            Image.new("RGB", (80, 40), (key, 110, 220)).save(buf, format="PNG")
            category = "山地" if key % 2 == 0 else "湖泊"
            db.execute(
                "INSERT INTO demo_assets VALUES (?, ?, ?, ?, ?)",
                (key, category, "测试图片", buf.getvalue(), '{"group":"fixture"}'),
            )
            if not simulated_peers:
                continue
            for engine in ("ray", "daft"):
                # 一条缺失和一条错误用于验证分类，不代表另一引擎的真实输出。
                if engine == "daft" and key == 5:
                    continue
                red = 0 if engine == "daft" and key == 8 else key
                db.execute(
                    "INSERT INTO demo_results VALUES (?, ?, 80, 40, ?, '{}')",
                    (engine, key, json.dumps([red, 110, 220])),
                )
        db.commit()


def main():
    with TemporaryDirectory() as directory:
        path = str(Path(directory) / "fixture.db")
        prepare(path)
        report = execute(SQLiteFixture(path), 4, 2, 2)
        assert report["verified_count"] == 12
        assert report["cross_engine"]["ray"]["match"] == 12
        assert report["cross_engine"]["daft"] == {
            "match": 10,
            "mismatch": 1,
            "missing": 1,
        }
        print(
            json.dumps(
                {"backend": "SQLite fixture", "synthetic_peer_results": True, **report},
                ensure_ascii=False,
                indent=2,
            )
        )


if __name__ == "__main__":
    main()
