"""验证 Spark 图文处理、逐键回读和任务闭包。"""

import json
import sqlite3
from contextlib import closing
from functools import partial
from io import BytesIO
from unittest.mock import MagicMock

import pymysql
import pytest
from PIL import Image
from pyspark import cloudpickle

import spark_bridge as bridge
from fixture_demo import SQLiteFixture, prepare


def test_sparse_ranges_and_empty_table():
    assert bridge.ranges(None, None, 0, 4) == []
    last = 2**63 - 1
    assert bridge.ranges(last - 3, last, 2, 4) == [
        (0, last - 3, last - 2),
        (1, last - 1, last),
    ]


def test_rgb_order_and_unicode():
    image = Image.new("RGB", (3, 1))
    image.putpixel((0, 0), (1, 2, 3))
    data = BytesIO()
    image.save(data, format="PNG")
    row = bridge.process((7, "湖泊", "图🌊文", data.getvalue(), b'{"i":1}'))
    assert row[:3] == (7, 3, 1)
    assert json.loads(row[3]) == [0.3333, 0.6667, 1.0]
    assert json.loads(row[4]) == {
        "category": "湖泊",
        "caption_length": 3,
        "metadata_keys": ["i"],
    }


@pytest.mark.parametrize(
    ("actual", "status"),
    [
        (None, "missing"),
        ((3, 1, b"[0.3333,0.6667,1]"), "match"),
        ((3, 1, [0.33329999, 0.66669999, 1]), "match"),
        ((3, 1, [0.3334, 0.6667, 1]), "mismatch"),
        ((1, 3, [0.3333, 0.6667, 1]), "mismatch"),
        ((3, 1, "[0.3333,0.6667]"), "mismatch"),
        ((3, 1, "bad-data"), "mismatch"),
    ],
)
def test_peer_comparison(actual, status):
    assert bridge.check((7, 3, 1, "[0.3333,0.6667,1]", "{}"), actual) == status


def test_partition_replay_is_idempotent_and_does_not_change_peers(tmp_path):
    path = str(tmp_path / "sample.db")
    prepare(path)
    store = SQLiteFixture(path)
    parts = bridge.ranges(*store.bounds(), 4)
    with closing(sqlite3.connect(path)) as db:
        peers = db.execute(
            "SELECT * FROM demo_results WHERE engine != 'spark' ORDER BY engine,asset_id"
        ).fetchall()
        for _ in range(2):
            facts = list(bridge.process_partition(parts, store=store, batch_size=2))
            assert len(facts) == 12
            assert db.execute(
                "SELECT COUNT(*) FROM demo_results WHERE engine='spark'"
            ).fetchone() == (12,)
            assert (
                db.execute(
                    "SELECT * FROM demo_results WHERE engine != 'spark' ORDER BY engine,asset_id"
                ).fetchall()
                == peers
            )
            assert sum(row[10] == "missing" for row in facts) == 1
            assert sum(row[10] == "mismatch" for row in facts) == 1


def test_own_readback_must_match(tmp_path):
    path = str(tmp_path / "sample.db")
    prepare(path)
    store = MagicMock()
    store.batches.return_value = SQLiteFixture(path).batches(1, 1, 1)
    store.write_and_check.return_value = ([], 0)
    with pytest.raises(RuntimeError, match="asset_id=1"):
        list(bridge.process_partition([(0, 1, 1)], store=store, batch_size=2))


def test_no_credentials_in_partition_function_or_exception(monkeypatch):
    for key in ("HOST", "USER", "PASSWORD", "DATABASE"):
        monkeypatch.setenv("OCEANSEEK_" + key, "fake-secret-for-tests")
    monkeypatch.setenv("OCEANSEEK_PORT", "2881")
    store = bridge.OceanSeek()
    function = partial(bridge.process_partition, store=store, batch_size=32)
    assert b"fake-secret-for-tests" not in cloudpickle.dumps(function)
    connect = MagicMock(
        side_effect=pymysql.err.OperationalError(1045, "fake-secret-for-tests")
    )
    monkeypatch.setattr(pymysql, "connect", connect)
    for call in (
        store.bounds,
        lambda: list(store.batches(1, 5, 2)),
        lambda: store.write_and_check([(1, 2, 2, "[]", "{}")]),
    ):
        with pytest.raises(RuntimeError) as exc:
            call()
        assert b"fake-secret-for-tests" not in cloudpickle.dumps(exc.value)
        assert exc.value.__context__ is None
    assert connect.call_count == 3


def test_retry_uncertain_commit_and_check_keys(monkeypatch):
    first, second = MagicMock(), MagicMock()
    first.__enter__.return_value.commit.side_effect = pymysql.err.OperationalError(
        2013, "connection lost"
    )
    connect = MagicMock(side_effect=[first, second])
    monkeypatch.setattr(bridge, "_connect", connect)
    batch = [(8, 4, 3, "[1,2,3]", "{}")]
    _, retries = bridge.OceanSeek().write_and_check(batch)
    assert retries == 1
    for db in (first, second):
        cur = db.__enter__.return_value.cursor.return_value.__enter__.return_value
        cur.executemany.assert_called_once_with(bridge.UPSERT, [("spark", *batch[0])])
    cur.execute.assert_called_once_with(
        bridge.COMPARE.format(
            measurement="CASE asset_id WHEN %s THEN L2_DISTANCE(feature, %s) END",
            keys="%s",
        ),
        (8, "[1,2,3]", 8),
    )


def test_compare_full_vectors_before_text_rounding(monkeypatch):
    db = MagicMock()
    monkeypatch.setattr(bridge, "_connect", lambda: db)
    cur = db.__enter__.return_value.cursor.return_value.__enter__.return_value
    expected = "[31.9368,123.4947,171.1659]"
    rounded = "[31.9368,123.495,171.166]"
    rows = [(5, 4, 3, expected, "{}"), (9, 2, 3, "[1,2,3]", "{}")]
    cur.fetchall.return_value = [
        ("spark", 5, 4, 3, 0.0),
        ("ray", 5, 4, 3, 0.0000001),
        ("spark", 9, 2, 3, 0.0),
    ]
    records, _ = bridge.OceanSeek().write_and_check(rows)
    sql, params = cur.execute.call_args.args
    assert sql.count("WHEN %s THEN L2_DISTANCE(feature, %s)") == 2
    assert params == (5, expected, 9, "[1,2,3]", 5, 9)
    assert bridge.check(rows[0], (4, 3, rounded)) == "mismatch"
    assert bridge.check(rows[0], records[0][2:]) == "match"
    assert bridge.check(rows[0], records[1][2:]) == "mismatch"
    assert bridge.check(rows[1], records[2][2:]) == "match"
