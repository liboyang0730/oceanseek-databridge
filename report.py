"""从受控演示库导出本次验证结果。只适用于 fixture.py 产生的合成样本。"""

import argparse
import base64
import json
from pathlib import Path

from fixture import ENGINES, connect, samples, verify


def snapshot(cur):
    cur.execute("SELECT COUNT(*) FROM demo_assets")
    count = cur.fetchone()[0]
    if not 1 <= count <= 512:
        raise ValueError("演示报告应包含 1 到 512 条合成样本")
    expected = {
        key: (kind, caption, data) for key, kind, caption, data, _ in samples(count)
    }
    cur.execute("""SELECT a.asset_id,a.category,a.caption,a.image_bytes,r.engine,r.width,r.height,
                        r.feature,L2_DISTANCE(r.feature,ref.feature)
                 FROM demo_assets a JOIN demo_results r ON a.asset_id=r.asset_id
                 JOIN demo_results ref ON ref.asset_id=a.asset_id AND ref.engine='ray'
                 WHERE r.engine IN ('ray','daft','spark','flink')
                 ORDER BY a.asset_id, r.engine""")
    assets = {}
    for key, kind, caption, data, engine, w, h, vec, delta in cur.fetchall():
        if expected.get(key) != (kind, caption, data):
            raise ValueError("拒绝导出非演示图片或说明")
        record = assets.setdefault(
            key,
            {
                "id": key,
                "kind": kind,
                "title": caption,
                "png": base64.b64encode(data).decode("ascii"),
                "width": w,
                "height": h,
                "engines": {},
            },
        )
        record["engines"][engine] = {"rgb": json.loads(vec), "delta": float(delta)}
    if len(assets) != count or any(
        set(r["engines"]) != set(ENGINES) for r in assets.values()
    ):
        raise ValueError("样本或引擎结果不完整")
    checks = verify(cur, ENGINES)
    cur.execute("SELECT VERSION()")
    return {
        "version": cur.fetchone()[0],
        "assets": list(assets.values()),
        "checks": checks,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--runs", type=Path, help="本轮运行的 JSON 统计所在目录")
    args = parser.parse_args()
    root = Path(__file__).parent
    with connect() as db, db.cursor() as q:
        report = snapshot(q)
    report["runs"] = {
        p.stem: json.loads(p.read_text())
        for p in (args.runs.glob("*.json") if args.runs else [])
        if p.stem
        in {
            "spark",
            "daft",
            "daft-coast",
            "ray-data",
            "flink-partial",
            "flink-complete",
            "flink-incremental",
            "flink-replay",
        }
    }
    payload = json.dumps(report, ensure_ascii=False, separators=(",", ":"), default=str)
    page = (root / "explorer.html").read_text()
    (root / "report.html").write_text(
        page.replace("/* DATA */null", payload.replace("<", r"\u003c"))
    )
    print(f"已导出 {len(report['assets'])} 条合成样本和验证结果")
