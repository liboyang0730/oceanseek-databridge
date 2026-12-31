"""离线验证 Ray Data 适配器的边界、序列化与重放语义。"""

import base64
import json
from io import BytesIO
from unittest.mock import MagicMock

import pyarrow as pa
import pymysql
import pytest
from PIL import Image
from ray import cloudpickle

import bridge
from bridge import (
    OceanSeek,
    OceanSeekDatasink,
    OceanSeekDatasource,
    Span,
    run,
    transform,
)
from fixture_demo import SQLiteFixture, prepare


def test_ranges_are_disjoint_even_at_bigint_limit():
    end = 2**63 - 1
    span = Span(end - 9, end, 5)
    assert span.split(3) == [(end - 9, end - 7), (end - 6, end - 4), (end - 3, end)]
    assert span.split(100)[-1] == (end - 1, end)
    assert Span(None, None, 0).split(4) == []


def test_empty_table_needs_no_ray_cluster():
    store = MagicMock()
    store.scalar_row.side_effect = [(None, None, 0), (0,)]
    summary = run(store)
    assert summary["shards"] == []
    assert summary["read_count"] == summary["written_count"] == 0
    store.upsert.assert_not_called()


def test_sparse_ids_and_per_task_limit(tmp_path):
    path = str(tmp_path / "data.db")
    prepare(path)
    store = SQLiteFixture(path)
    source = OceanSeekDatasource(
        store, Span(*store.scalar_row(bridge.BOUNDS)), batch_size=2
    )
    blocks = [block for task in source.get_read_tasks(4) for block in task()]
    assert max(len(block) for block in blocks) == 2
    assert [row["asset_id"] for b in blocks for row in b.to_pylist()] == [
        1,
        2,
        5,
        8,
        14,
        19,
        20,
        30,
        32,
        40,
        41,
        48,
    ]
    limited = source.get_read_tasks(4, per_task_row_limit=1)
    assert sum(len(b) for task in limited for b in task()) == 4


def test_thumbnail_and_channel_means():
    out = BytesIO()
    image = Image.new("RGB", (3, 1))
    image.putpixel((0, 0), (1, 2, 3))
    image.save(out, format="PNG")
    batch = pa.Table.from_pylist(
        [
            {
                "asset_id": 3,
                "image_bytes": out.getvalue(),
                "caption": "海洋🌊",
                "category": "海",
                "metadata": '{"source":"value"}',
                "reader": 11,
                "shard": 1,
            }
        ]
    )
    row = transform(batch).to_pylist()[0]
    assert json.loads(row["feature"]) == [0.3333, 0.6667, 1.0]
    result = json.loads(row["result"])
    assert result["caption_length"] == 3
    assert result["metadata_keys"] == ["source"]
    assert Image.open(
        BytesIO(base64.b64decode(result["thumbnail_png_base64"]))
    ).size == (3, 1)
    assert row["width"] == 3 and row["height"] == 1
    assert "image_bytes" not in row and "caption" not in row


def test_write_replay_preserves_other_engine_and_retries_once(tmp_path):
    path = str(tmp_path / "data.db")
    prepare(path)
    store = SQLiteFixture(path)
    source = OceanSeekDatasource(
        store, Span(*store.scalar_row(bridge.BOUNDS)), batch_size=3
    )
    sink = OceanSeekDatasink(store, 2)
    blocks = [transform(block) for task in source.get_read_tasks(4) for block in task()]
    first = sink.write(blocks, None)
    assert first["retries"] == 1 and first["written"] == 12
    assert sink.write(blocks, None)["retries"] == 0
    assert store.scalar_row(bridge.VERIFY, ("ray",)) == (12,)
    assert store.scalar_row("SELECT feature FROM demo_results WHERE engine='daft'") == (
        "[0,0,0]",
    )


def _fake_env(monkeypatch):
    for key in ("HOST", "USER", "PASSWORD", "DATABASE"):
        monkeypatch.setenv(f"OCEANSEEK_{key}", "private-local-value")
    monkeypatch.setenv("OCEANSEEK_PORT", "2881")


def test_credentials_absent_from_workers_and_failures(monkeypatch):
    _fake_env(monkeypatch)
    store = OceanSeek()
    source = OceanSeekDatasource(store, Span(1, 4, 4), 2)
    tasks = source.get_read_tasks(2)
    payload = cloudpickle.dumps((source, tasks, OceanSeekDatasink(store, 2), transform))
    assert b"private-local-value" not in payload

    def denied(**kwargs):
        raise pymysql.err.OperationalError(1045, "rejected private-local-value")

    monkeypatch.setattr(pymysql, "connect", denied)
    for fn in (
        lambda: store.scalar_row(bridge.BOUNDS),
        lambda: list(tasks[0]()),
        lambda: store.upsert([]),
    ):
        with pytest.raises(RuntimeError) as error:
            fn()
        assert error.value.__context__ is None
        assert b"private-local-value" not in cloudpickle.dumps(error.value)


def test_mysql_reconnects_after_commit_error(monkeypatch):
    _fake_env(monkeypatch)
    first, second = MagicMock(), MagicMock()
    first.__enter__.return_value.commit.side_effect = pymysql.err.OperationalError(
        2013, "connection lost"
    )
    connect = MagicMock(side_effect=[first, second])
    monkeypatch.setattr(pymysql, "connect", connect)
    batch = pa.Table.from_pylist(
        [
            {
                "asset_id": 71,
                "width": 3,
                "height": 5,
                "feature": "[5,6,7]",
                "result": "{}",
                "reader": 1,
                "mapper": 2,
                "shard": 3,
                "engine": "daft",
            }
        ]
    )
    report = OceanSeekDatasink(OceanSeek(), 32).write([batch], None)
    assert report["retries"] == 1 and report["written"] == 1
    for db in [first, second]:
        cursor = db.__enter__.return_value.cursor.return_value.__enter__.return_value
        cursor.executemany.assert_called_once_with(
            bridge.WRITE, [("ray", 71, 3, 5, "[5,6,7]", "{}")]
        )
    assert connect.call_count == 2


def test_oceanseek_rejects_other_tables_and_engine_before_connecting():
    store = OceanSeek()
    with pytest.raises(ValueError):
        store.scalar_row("SELECT * FROM other_table")
    with pytest.raises(ValueError):
        store.upsert([("daft", 8, 1, 1, "[1,2,3]", "{}")])


def test_retry_budget_and_permanent_failure(monkeypatch):
    monkeypatch.setattr(bridge.time, "sleep", lambda _: None)
    store = MagicMock()
    store.upsert.side_effect = bridge.TemporaryWriteError("temporary")
    with pytest.raises(bridge.TemporaryWriteError):
        bridge._write_batch(store, [("ray", 8, 1, 1, "[1,2,3]", "{}")])
    assert store.upsert.call_count == 3
    store.reset_mock()
    store.upsert.side_effect = RuntimeError("permanent")
    with pytest.raises(RuntimeError):
        bridge._write_batch(store, [("ray", 8, 1, 1, "[1,2,3]", "{}")])
    assert store.upsert.call_count == 1
