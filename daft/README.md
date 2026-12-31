# OceanSeek DataBridge｜多模态数据桥 · Daft

用 Daft 从 OceanSeek 读取一批图片、说明文字和 JSON 元数据，按分类或说明长度过滤，再计算原图尺寸和 RGB 三通道均值。结果按 `(engine, asset_id)` 写回，便于和其他引擎逐条核对。

## 先离线验证

在当前目录用 Python 3.12 建立独立环境。下面的测试不需要数据库账号。

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-test.txt
python -m pytest -q
```

测试使用真实的 Daft DataFrame、图片解码和自定义读写接口。临时 SQLite 负责模拟数据库，测试适配器转换占位符和主键冲突语法，用文本列保存向量参数。它覆盖不连续主键、原图逐通道均值、中文及表情符号长度、先过滤再解码、坏图、空表和失败重试。OceanSeek 的 `VECTOR(3)` 转换需要通过下方连接实测。

## 连接 OceanSeek

使用项目公共数据准备步骤创建并填充演示表。仅运行示例时安装 `requirements.txt` 即可。账号需要读取 `demo_assets` 和插入、更新 `demo_results` 的权限。

| 表 | 用到的列 |
| --- | --- |
| `demo_assets` | `asset_id` 为正数 BIGINT 主键，可以不连续。另有 `category`、`caption`、`image_bytes`（RGB PNG）与 `metadata`（JSON）。输入列均非空。 |
| `demo_results` | 联合主键 `(engine, asset_id)`，另有 `width`、`height`、`feature VECTOR(3)` 和 `result JSON`。 |

在运行环境中设置 `OCEANSEEK_HOST`、`OCEANSEEK_PORT`、`OCEANSEEK_USER`、`OCEANSEEK_PASSWORD` 和 `OCEANSEEK_DATABASE`。凭据由执行读写的进程读取，无需写进源码或命令参数。

```bash
python demo.py
python demo.py --batch-size 8
python demo.py --category coast --min-caption-length 2
```

第一条处理全表。第二条改用 8 行一批，结果应与第一次一致。第三条只处理分类为 `coast`且说明至少有两个字符的记录。请按实际数据替换分类名。筛选只影响本次写入，既有结果不会被删除。

例如，在含有三行数据的测试库中运行全表命令，标准输出为一行 JSON。

```json
{"engine": "daft", "read_count": 3, "written_count": 3, "write_retries": 0}
```

- `read_count` 为本轮扫描的行数，读取阶段会校验它和启动时的源表计数是否一致。
- `written_count` 为通过筛选并成功提交的行数。重跑时已存在的行也会计入，每行只计一次。
- `write_retries` 为本次成功运行中各写入批次发生的重试次数之和。

## 看一条数据如何处理

1. `OceanSeekSource` 查询起始行数和最大主键。`AssetScan` 只读所需的五列，按 `asset_id` 顺序从上一页末尾向后取一批。运行期间新追加且超过起始上界的行留到下次处理。多页读取使用独立连接，演示时应保持输入稳定。
2. `transform` 在 Daft 中用 `where` 和 `length` 过滤，再通过 `decode_image` 解码。分类和长度筛选位于 Daft 端，能省掉未选中图片的解码，但这些图片的字节仍会通过数据库连接传入。
3. `select` 提取尺寸、分类、说明字符数和来源。`jq` 读取 `metadata.source`，缺失时使用 `demo_assets`。`image_to_tensor` 将 RGB 原图转为张量，`mean_rgb` 在高、宽两个维度上计算均值。每个通道取值为 0 到 255，保留四位小数。
4. `write_sink` 通过 `OceanSeekSink` 将 `[R,G,B]` 字符串和 JSON 结果作为 SQL 参数写入。重试只覆盖 `engine='daft'` 对应的主键，其他引擎的结果保持原样。

对照一张 3×1 的测试图，三个像素分别为 `(0,1,2)`、`(5,255,1)`、`(2,2,3)`。写入参数应为 `[2.3333,86.0000,2.0000]`。可用下方查询核对结果及原始分类。

```sql
SELECT a.asset_id, a.category, CHAR_LENGTH(a.caption) AS caption_length,
       d.width, d.height, d.feature, d.result
FROM demo_assets a
LEFT JOIN demo_results d ON d.asset_id = a.asset_id AND d.engine = 'daft'
ORDER BY a.asset_id;
```

## 中断后重跑

每批独立提交。遇到锁等待超时、死锁或指定的连接错误，程序以新连接重试，单次操作最多尝试三次。测试分别模拟了提交前失败和提交成功后回执丢失，后者由联合主键和 `ON DUPLICATE KEY UPDATE` 保证重放不产生重复行。鉴权失败和坏图会让进程返回非零退出码。修复后可执行原命令，之前提交的批次会按主键更新。

进一步阅读可参考 Daft 的[自定义读写接口](https://docs.daft.ai/en/stable/connectors/custom/)、[图像解码](https://docs.daft.ai/en/stable/api/functions/decode_image/)和[图像张量转换](https://docs.daft.ai/en/stable/api/functions/image_to_tensor/)。
