# OceanSeek DataBridge｜多模态数据桥

## Ray Data 批处理

这条流水线读取 OceanSeek 中的图片、描述和元数据，在 Ray 工作进程中计算 RGB 均值并生成缩略图，再把结果按资产 ID 写回 OceanSeek。驱动进程只查询主键边界和总量，并汇总任务统计。

```text
demo_assets → OceanSeekDatasource → Arrow 批次 → map_batches(transform)
            → OceanSeekDatasink → demo_results → 回读核对
```

### 安装与运行

在本目录使用 Python 3.12 和 [Ray Data 2.61.0](https://docs.ray.io/en/latest/data/api/doc/ray.data.read_datasource.html)。

```bash
uv venv --python 3.12
uv pip install -r requirements.txt
```

用项目提供的演示库准备两张表。运行账号需要 `demo_assets` 的读取权限和 `demo_results` 的读取、插入、更新权限。脚本不执行建表或删除操作。

| 表 | 必需字段 |
| --- | --- |
| `demo_assets` | `asset_id BIGINT PRIMARY KEY`、`category VARCHAR(32)`、`caption VARCHAR(512)`、`image_bytes MEDIUMBLOB`、`metadata JSON` |
| `demo_results` | `engine VARCHAR(16)`、`asset_id BIGINT`、`width INT`、`height INT`、`feature VECTOR(3)`、`result JSON`，联合主键为 `(engine, asset_id)` |

源表各列均非空，图片为 RGB PNG。启动前通过受信任的终端或密钥管理工具注入 `OCEANSEEK_HOST`、`OCEANSEEK_PORT`、`OCEANSEEK_USER`、`OCEANSEEK_PASSWORD` 和 `OCEANSEEK_DATABASE`。空密码也需要定义相应变量。

```bash
.venv/bin/python demo.py
.venv/bin/python demo.py --shards 4 --workers 2 --batch-size 32
```

两条命令参数等价。每次运行都会处理全表，仅更新 `engine='ray'` 的对应结果。首次运行 Ray 时会创建本机运行目录和认证文件。工作进程在本机启动并直接从环境读取连接配置，连接对象和密码不会放进 Ray 任务参数。标准输出是 JSON，Ray 日志走标准错误。

### 结果检查

- `read_count` 统计进入写入阶段的源记录，每个输入对应一个结果。`written_count` 统计已确认提交的逻辑行，重复执行同一更新也只计一行。`verified_count` 通过源表和结果表按主键关联回读。三个计数与运行前的源表行数必须一致。
- `shards` 列出每个主键闭区间及行数。区间覆盖空洞和不连续 ID。主键分布不均匀时，各分片处理量可能不同。
- `workers_limit` 是本机预留给 Ray 的 CPU 数。三个 `*_processes` 字段来自各阶段实际参与处理的进程数量，不能直接推算同时执行的任务数。`write_tasks` 是完成的写任务数，`write_retries` 是批写重试次数。
- 每条 `feature` 为原图红、绿、蓝通道的像素平均值，范围 0 至 255，四舍五入至小数点后四位。`result` 包含分类、描述字符数、JSON 对象的键名和最长边 64 像素的 PNG 缩略图 Base64。向量和 JSON 都作为 SQL 参数传入。

可在 OceanSeek 核对实际写入的维度和颜色特征。

```sql
SELECT engine, asset_id, width, height, feature, JSON_EXTRACT(result, '$.caption_length') AS chars
FROM demo_results WHERE engine = 'ray' ORDER BY asset_id LIMIT 5;
```

### 失败与重跑

每个分片用服务端游标按主键顺序读取。每个写批次单独提交，遇到锁等待超时、死锁或连接中断时重新连接，最多重试两次。即使事务已提交但回执丢失，按联合主键执行相同的 `INSERT ... ON DUPLICATE KEY UPDATE` 也会更新原行。其他错误会让任务失败。已提交的批次会保留，修复后可以重跑整表。

各分片使用独立连接。演示时请保持源数据稳定，避免其他进程同时修改同一批 Ray 结果。回读只核对当前源数据对应的键数，无法检测内容变更，也不会清理源表删除后留下的旧结果。

### 无 OceanSeek 环境时验证

```bash
uv pip install pytest
.venv/bin/python -m pytest -q
.venv/bin/python fixture_demo.py
```

[本地输出样例](demo-output.json) 来自真实 Ray Data 流水线与临时 SQLite 测试库，使用 12 个非连续 ID、4 个分片、2 个 CPU 和每批 2 行。测试库在首次成功提交后模拟一次回执丢失，重试后仍只有 12 个 Ray 结果键，并核对逐行 RGB 值和另一引擎的已有记录。该样例用于验证分片、处理和幂等行为，OceanSeek 的向量列与 SQL 兼容性需通过 `demo.py` 实测。
