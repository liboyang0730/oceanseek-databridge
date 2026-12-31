"""真实 Daft 管道测试，使用 SQLite 模拟数据库边界，无需配置远端连接。"""

import json
import os
import sqlite3
from io import BytesIO

import pymysql
import pytest
from PIL import Image

os.environ.setdefault("DAFT_ANALYTICS_ENABLED", "0")
os.environ.setdefault("DAFT_PROGRESS_BAR", "0")

import oceanseek_daft as bridge


def png(pixels):
    image = Image.new("RGB", (len(pixels), 1))
    for x, value in enumerate(pixels):
        image.putpixel((x, 0), value)
    data = BytesIO()
    image.save(data, "PNG")
    return data.getvalue()


class LocalConnection:
    """适配占位符和 UPSERT 方言，事务、唯一键和查询交给临时 SQLite。"""

    def __init__(self, path):
        self.db = sqlite3.connect(path)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.db.close()

    def cursor(self):
        return LocalCursor(self.db)

    def commit(self):
        self.db.commit()


class LocalCursor(sqlite3.Cursor):
    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def execute(self, sql, params=()):
        return super().execute(sql.replace("%s", "?"), params)

    def executemany(self, sql, params):
        sql = sql.replace("%s", "?").replace(
            "ON DUPLICATE KEY UPDATE", "ON CONFLICT(engine,asset_id) DO UPDATE SET"
        )
        for field in ("width", "height", "feature", "result"):
            sql = sql.replace(f"VALUES({field})", f"excluded.{field}")
        return super().executemany(sql, params)


@pytest.fixture
def local(tmp_path, monkeypatch):
    path = tmp_path / "assets.db"
    monkeypatch.setattr(bridge, "connect", lambda: LocalConnection(path))
    db = sqlite3.connect(path, isolation_level=None)
    db.executescript("""
        CREATE TABLE demo_assets(asset_id INTEGER PRIMARY KEY, category TEXT, caption TEXT, image_bytes BLOB, metadata TEXT);
        CREATE TABLE demo_results(engine TEXT, asset_id INTEGER, width INTEGER, height INTEGER, feature TEXT,
                                  result TEXT, PRIMARY KEY(engine,asset_id));
    """)
    db.executemany(
        "INSERT INTO demo_assets VALUES (?,?,?,?,?)",
        [
            (1, "照片", "一张图🌅", png([(0, 1, 2), (5, 255, 1), (2, 2, 3)]), '{"source":"相册"}'),
            (8, "素材", "x", png([(255, 0, 128)]), b"{}"),
            (9223372036854775807, "照片", "图", png([(1, 2, 3)]), '{"tag":"小图"}'),
        ],
    )
    try:
        yield db
    finally:
        db.close()


def test_round_trip_and_replay(local):
    local.execute("INSERT INTO demo_results(engine, asset_id, width) VALUES ('ray', 1, 123)")
    for _ in range(2):
        assert bridge.run(batch_size=1) == {
            "engine": "daft",
            "read_count": 3,
            "written_count": 3,
            "write_retries": 0,
        }
    rows = local.execute(
        "SELECT asset_id, width, height, feature, result FROM demo_results WHERE engine='daft' ORDER BY asset_id"
    ).fetchall()
    assert [r[0] for r in rows] == [1, 8, 9223372036854775807]
    assert rows[0][1:4] == (3, 1, "[2.3333,86.0000,2.0000]")
    assert json.loads(rows[0][4]) == {"caption_length": 4, "category": "照片", "source": "相册"}
    assert json.loads(rows[1][4])["source"] == "demo_assets"
    assert local.execute("SELECT width FROM demo_results WHERE engine='ray'").fetchone() == (123,)
    local.execute("UPDATE demo_assets SET image_bytes=? WHERE asset_id=1", (png([(8, 9, 10)]),))
    bridge.run(category="照片")
    assert local.execute(
        "SELECT width, feature FROM demo_results WHERE engine='daft' AND asset_id=1"
    ).fetchone() == (
        1,
        "[8.0000,9.0000,10.0000]",
    )


def test_filter_before_decode(local):
    local.execute("UPDATE demo_assets SET image_bytes=? WHERE asset_id>1", (b"invalid",))
    stats = bridge.run(category="照片", min_caption_length=2)
    assert (stats["read_count"], stats["written_count"]) == (3, 1)
    assert local.execute("SELECT asset_id FROM demo_results").fetchall() == [(1,)]
    assert bridge.run(category="不存在")["written_count"] == 0
    assert local.execute("SELECT COUNT(*) FROM demo_results").fetchone() == (1,)


def test_lost_commit_reply(local, monkeypatch):
    committed = LocalConnection.commit
    attempts = []

    def unreliable_commit(connection):
        committed(connection)
        attempts.append(1)
        if len(attempts) == 1:
            raise pymysql.OperationalError(2013, "提交回执丢失")

    monkeypatch.setattr(LocalConnection, "commit", unreliable_commit)
    stats = bridge.run(category="素材")
    assert (stats["write_retries"], stats["written_count"]) == (1, 1)
    assert local.execute("SELECT engine, asset_id FROM demo_results").fetchall() == [("daft", 8)]


@pytest.mark.parametrize(("code", "expected"), [(1213, 3), (1045, 1)])
def test_retry_limit_and_error_redaction(monkeypatch, code, expected):
    attempts = []

    def failure():
        attempts.append(1)
        raise pymysql.OperationalError(code, "private-host")

    monkeypatch.setattr(bridge, "connect", failure)
    with pytest.raises(RuntimeError) as error:
        bridge.run()
    assert "private-host" not in str(error.value)
    assert len(attempts) == expected


def test_empty_source_and_bad_limits(local):
    local.execute("DELETE FROM demo_assets")
    stats = bridge.run()
    assert stats["read_count"] == stats["written_count"] == 0
    with pytest.raises(ValueError):
        bridge.run(batch_size=0)
    with pytest.raises(ValueError):
        bridge.run(min_caption_length=-1)


def test_one_bad_image_stops_the_run(local):
    local.execute("UPDATE demo_assets SET image_bytes=? WHERE asset_id=8", (b"invalid",))
    with pytest.raises(Exception, match="(?i)(image|decode)"):
        bridge.run(category="素材")
    assert local.execute("SELECT COUNT(*) FROM demo_results").fetchone() == (0,)


def test_transient_failure_before_commit(local, monkeypatch):
    commit = LocalConnection.commit
    attempts = []

    def first_commit_fails(connection):
        attempts.append(1)
        if len(attempts) == 1:
            raise pymysql.OperationalError(1213, "死锁回滚")
        commit(connection)

    monkeypatch.setattr(LocalConnection, "commit", first_commit_fails)
    stats = bridge.run(category="素材")
    assert stats["write_retries"] == 1
    assert local.execute("SELECT engine, asset_id FROM demo_results").fetchall() == [("daft", 8)]
