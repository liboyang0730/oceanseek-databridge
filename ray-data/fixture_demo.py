"""本地验证使用真实 Ray Data 与临时 SQLite，完全不连接 OceanSeek。"""

import json
import sqlite3
from contextlib import closing
from dataclasses import dataclass
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory

from PIL import Image

from bridge import READ, TemporaryWriteError
from demo import execute


@dataclass(frozen=True)
class SQLiteFixture:
    path: str

    def scalar_row(self, sql, params=()):
        with closing(sqlite3.connect(self.path)) as db:
            return db.execute(sql.replace("%s", "?"), params).fetchone()

    def batches(self, low, high, size):
        with closing(sqlite3.connect(self.path)) as db:
            rows = db.execute(READ.replace("%s", "?"), (low, high))
            while batch := rows.fetchmany(size):
                yield batch

    def upsert(self, rows):
        with closing(sqlite3.connect(self.path)) as db:
            db.executemany(
                """
                INSERT INTO demo_results VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(engine,asset_id) DO UPDATE SET width=excluded.width,
                height=excluded.height,feature=excluded.feature,result=excluded.result
            """,
                rows,
            )
            # 只在第一笔事务提交后模拟一次回执丢失。
            fail = db.execute("INSERT OR IGNORE INTO faults VALUES (1)").rowcount
            db.commit()
        if fail:
            raise TemporaryWriteError("模拟提交回执丢失")


def prepare(path):
    with closing(sqlite3.connect(path)) as db:
        db.executescript("""
            CREATE TABLE demo_assets (asset_id INTEGER PRIMARY KEY, category TEXT,
                caption TEXT, image_bytes BLOB, metadata TEXT);
            CREATE TABLE demo_results (engine TEXT, asset_id INTEGER, width INTEGER,
                height INTEGER, feature TEXT, result TEXT, PRIMARY KEY(engine, asset_id));
            CREATE TABLE faults (id INTEGER PRIMARY KEY);
            INSERT INTO demo_results VALUES ('daft', 1, 1, 1, '[0,0,0]', '{}');
        """)
        for asset in (1, 2, 5, 8, 14, 19, 20, 30, 32, 40, 41, 48):
            buf = BytesIO()
            Image.new("RGB", (80, 40), (asset, 110, 220)).save(buf, format="PNG")
            db.execute(
                "INSERT INTO demo_assets VALUES (?, ?, ?, ?, ?)",
                (asset, "彩色样片", "测试图片", buf.getvalue(), '{"group":"fixture"}'),
            )
        db.commit()


def main():
    with TemporaryDirectory() as folder:
        path = str(Path(folder) / "fixture.db")
        prepare(path)
        report = execute(SQLiteFixture(path), 4, 2, 2)
        with closing(sqlite3.connect(path)) as db:
            assert db.execute(
                "SELECT COUNT(*) FROM demo_results WHERE engine='ray'"
            ).fetchone() == (12,)
            assert db.execute(
                "SELECT feature FROM demo_results WHERE engine='daft'"
            ).fetchone() == ("[0,0,0]",)
            for asset, feature in db.execute(
                "SELECT asset_id,feature FROM demo_results WHERE engine='ray'"
            ):
                assert json.loads(feature) == [asset, 110, 220]
        assert report["write_retries"] == 1
        print(
            json.dumps(
                {
                    "backend": "SQLite fixture",
                    "simulated_commit_ack_loss": True,
                    **report,
                },
                indent=2,
            )
        )


if __name__ == "__main__":
    main()
