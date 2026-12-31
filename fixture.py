"""创建小型、可重复的 RGB 图文数据集并核验各引擎在 OceanSeek 的结果。"""

import argparse
import io
import json
import os
from pathlib import Path

import pymysql
from PIL import Image, ImageDraw, ImageStat

ENGINES = ("ray", "daft", "spark", "flink")


def connect():
    return pymysql.connect(
        host=os.environ["OCEANSEEK_HOST"],
        port=int(os.environ["OCEANSEEK_PORT"]),
        user=os.environ["OCEANSEEK_USER"],
        password=os.environ["OCEANSEEK_PASSWORD"],
        database=os.environ["OCEANSEEK_DATABASE"],
        charset="utf8mb4",
        connect_timeout=8,
    )


def samples(count):
    colors = ((10, 136, 217), (205, 73, 29), (1, 148, 115), (97, 79, 188))
    for i in range(count):
        ident = 1 + i + i // 5
        category = ("coast", "city", "forest", "night")[i % 4]
        title = ("潮汐观测", "城市剪影", "山林记录", "夜空巡查")[i % 4]
        w, h = 120 + i % 8 * 8, 80 + i % 7 * 4
        img = Image.new("RGB", (w, h), colors[i % 4])
        draw = ImageDraw.Draw(img)
        r = 8 + i % 17
        draw.ellipse((w - 2 * r - 9, 6, w - 9, 6 + 2 * r), fill=(255, 221, 134))
        for x in range(0, w, 10):
            dy = (x * 13 + i * 11) % (h // 3)
            draw.rectangle((x, h - 12 - dy, x + 8, h), fill=(13, 47 + i % 120, 67))
        data = io.BytesIO()
        img.save(data, "PNG")
        yield (
            ident,
            category,
            f"{title} · 样本 {ident:03} / RGB",
            data.getvalue(),
            json.dumps({"source": "synthetic", "batch": i // 12, "palette": i % 4}),
        )


def require(ok, message):
    if not ok:
        raise ValueError(message)


def seed(q, count):
    for sql in Path(__file__).with_name("schema.sql").read_text().split(";"):
        if sql.strip():
            q.execute(sql)
    # 允许在已知样本后追加，不覆盖已有数据或接受不匹配的同名表。
    rows = list(samples(count))
    q.execute(
        "SELECT asset_id, category, caption, image_bytes, metadata FROM demo_assets ORDER BY asset_id"
    )
    for index, existing in enumerate(q.fetchall()):
        require(
            index < count
            and tuple(existing[:4]) == rows[index][:4]
            and json.loads(existing[4]) == json.loads(rows[index][4]),
            "源表有非预期数据，请另选空的演示库",
        )
    q.executemany(
        """INSERT INTO demo_assets(asset_id,category,caption,image_bytes,metadata)
        VALUES(%s,%s,%s,%s,%s) ON DUPLICATE KEY UPDATE asset_id=VALUES(asset_id)""",
        rows,
    )
    q.execute("SELECT COUNT(*),SUM(OCTET_LENGTH(image_bytes)) FROM demo_assets")
    n, size = q.fetchone()
    require(n == count, "源表记录数与预期不一致")
    return {"rows": n, "png_bytes": int(size)}


def verify(q, names):
    q.execute("SELECT asset_id,caption,image_bytes FROM demo_assets ORDER BY asset_id")
    expected = {}
    for key, caption, source in q.fetchall():
        with Image.open(io.BytesIO(source)) as img:
            expected[key] = (
                img.width,
                img.height,
                len(caption),
                ImageStat.Stat(img).mean,
            )
    require(bool(expected), "源表为空")
    counts = {}
    for engine in names:
        q.execute(
            """SELECT asset_id, width, height, result FROM demo_results
                     WHERE engine=%s ORDER BY asset_id""",
            (engine,),
        )
        rows = q.fetchall()
        require([r[0] for r in rows] == list(expected), f"{engine} 输出主键缺失或重复")
        for key, w, h, result in rows:
            ew, eh, el, ev = expected[key]
            require((w, h) == (ew, eh), f"{engine} 样本 {key} 尺寸不一致")
            # 经文本协议读取的 VECTOR 可能只有六位有效数字。交由数据库比较原始精度。
            q.execute(
                "SELECT L2_DISTANCE(feature,%s) FROM demo_results WHERE engine=%s AND asset_id=%s",
                (json.dumps([round(v, 4) for v in ev]), engine, key),
            )
            distance = q.fetchone()[0]
            require(
                distance is not None and 0 <= distance < 0.00012,
                f"{engine} 样本 {key} 的向量距离异常",
            )
            require(
                json.loads(result)["caption_length"] == el,
                f"{engine} 样本 {key} 的说明长度错误",
            )
        counts[engine] = len(rows)
    q.execute(
        """SELECT a.asset_id, a.caption, ROUND(L2_DISTANCE(r.feature,'[10,136,217]'),4)
                 FROM demo_assets a JOIN demo_results r ON a.asset_id=r.asset_id
                 WHERE r.engine=%s AND a.category='coast'
                   AND JSON_UNQUOTE(JSON_EXTRACT(a.metadata,'$.source'))='synthetic'
                 ORDER BY L2_DISTANCE(r.feature,'[10,136,217]'),a.asset_id LIMIT 5""",
        (names[0],),
    )
    matches = q.fetchall()
    require(bool(matches), "未检索到海岸样本")
    return {"verified_rows": counts, "keys": len(expected), "nearest_coast": matches}


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["seed", "verify"])
    parser.add_argument("--count", type=int, default=48)
    parser.add_argument("--engines", nargs="+", choices=ENGINES, default=list(ENGINES))
    args = parser.parse_args()
    if not 1 <= args.count <= 10000:
        parser.error("count 应在 1 到 10000 之间")
    with connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT VERSION()")
        version = cur.fetchone()[0]
        report = (
            seed(cur, args.count)
            if args.action == "seed"
            else verify(cur, args.engines)
        )
        conn.commit()
        print(
            json.dumps({"database": version, **report}, ensure_ascii=False, default=str)
        )
