# OceanSeek DataBridge｜多模态数据桥 · Spark

用 PySpark 把 OceanSeek 中的图文按主键范围分区处理，按类别统计资产数、像素总量、描述字符数和平均颜色。脚本写回每张图的尺寸和 RGB 特征，再检查同一资产在 Ray Data、Daft 中的结果。

## 先离线验证

在本目录准备 Python 3.12、PySpark 3.5.9 和 Java 17。

```bash
uv venv --python 3.12
uv pip install -r requirements.txt pytest
```

如果本机没有 Java，可以在当前虚拟环境额外运行 `uv pip install jdk4py==17.0.9.2`。脚本优先使用已有的 `JAVA_HOME`，未设置时自动查找这个本地运行时。无需修改系统 Java 配置。

```bash
.venv/bin/python -m pytest -q
.venv/bin/python fixture_demo.py
```

[单引擎输出](demo-output.json) 来自真实 Spark 和临时 SQLite。脚本用 12 张 RGB PNG 构造两个分类，并为模拟的 Daft 记录特意留出一个缺失键和一个错误的 R 通道值。预期 `cross_engine.daft` 中的 `match`、`missing`、`mismatch` 依次为 10、1、1。这里的对照数据用来验证差异检测。

## 在同一批图上对照三个引擎

先按 [Ray Data](../ray-data/README.md) 和 [Daft](../daft/README.md) 的说明建立各自的虚拟环境。Daft 需要安装 `requirements-test.txt` 中的测试依赖。默认使用两个目录下的 `.venv/bin/python`，也可用 `--ray-python` 和 `--daft-python` 指定解释器。

```bash
.venv/bin/python cross_engine_demo.py
```

这次由三个引擎分别加工相同的 12 张非均色图片。图片面积不同，每张包含一个异色像素，能检验通道顺序及均值舍入。脚本检查每个 ID 是否有三条记录，并比较原图宽高、四位小数的 RGB 均值和描述字符数。[三引擎实测输出](cross-engine-output.json) 中，36 条记录全部一致。

两种离线演示都在临时 SQLite 中使用文本保存向量，运行结束自动清理测试库。OceanSeek 的 SQL 兼容性和向量读写需连接演示库验证。

## 连接 OceanSeek

使用项目的公共数据准备步骤创建演示表。账号需要读取 `demo_assets`，以及读取、插入和更新 `demo_results` 的权限。

| 表 | 输入与结果 |
| --- | --- |
| `demo_assets` | 正数主键 `asset_id BIGINT` 可不连续。其余列为 `category`、`caption`、`image_bytes`（RGB PNG）和 `metadata`（JSON）。各列均非空。 |
| `demo_results` | 联合主键 `(engine, asset_id)`，其余列为 `width`、`height`、`feature VECTOR(3)` 和 `result JSON`。 |

在受信任的环境中设置 `OCEANSEEK_HOST`、`OCEANSEEK_PORT`、`OCEANSEEK_USER`、`OCEANSEEK_PASSWORD` 和 `OCEANSEEK_DATABASE`。工作进程直接从环境读取配置。连接和密码不作为任务参数传递，也不写入 Spark 配置。

先在同一份源数据上运行 Ray Data 和 Daft 的全表演示，再运行 Spark。可以单独运行 Spark，此时缺少的对照记录会归入 `missing`。

```bash
.venv/bin/python demo.py --shards 4 --workers 2 --batch-size 32
```

省略这些参数也会按相同设置处理全表。脚本以 `local[2]` 启动本机 Spark，按主键闭区间创建 4 个分片，通过 [mapPartitions](https://spark.apache.org/docs/3.5.9/api/python/reference/api/pyspark.RDD.mapPartitions.html) 在分区内逐批读取、解码和写回。驱动进程只接收汇总数据。Spark SQL 缓存每张图的计算与回读信息，供类别聚合和主键去重使用。标准输出为 JSON，运行日志写入标准错误。

## 如何读结果

| 字段 | 含义 |
| --- | --- |
| `read_count`、`written_count`、`verified_count` | 实际处理行数、已确认写入的唯一键数、回读校验通过的唯一键数。Spark 自身回读缺失、尺寸或特征错误会中止任务。 |
| `categories` | 每类的图片数、总像素数及描述字符总数。三个 `mean_*` 值是对每张图的 RGB 均值做等权平均。 |
| `cross_engine` | 按 `asset_id` 比较 Ray 和 Daft。宽高必须相同。OceanSeek 按主键对照完整的期望向量，只有库内计算的 `L2_DISTANCE` 等于零才算匹配，避免向量文本显示精度影响判断。分别报告匹配、缺失和不一致条数。 |
| `shards`、`worker_processes` | 分片主键范围、实际行数和参与处理的工作进程数。主键稀疏时分片可能为空。 |
| `write_retries` | 发生临时连接故障、死锁或锁等待超时时的批次重试总数。每批最多重试两次。 |

每批仅更新 `engine='spark'` 的记录，使用联合主键幂等写入。若提交回执丢失，可以安全重放相同批次。运行失败时，已提交的批次会保留。排查问题后可重新运行。输入和其他引擎的记录在核验期间应保持稳定，各分区不共享跨连接快照。
