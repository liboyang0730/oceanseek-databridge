# OceanSeek DataBridge｜一份图文数据，四种计算引擎

**OceanSeek 已经能接入哪些计算引擎？** 如果团队用 Ray Data 批量加工图片，用 Daft 挑出特定类别，用 Spark 做离线统计，再让 Flink 补齐遗漏的任务，这些作业能不能从同一张表开始，处理完还用同一条 SQL 查结果？

在 OceanSeek 4.6.3.0 上，四个示例各自读完了同一批 48 张图片。我们用原图重算特征，逐条核对了写回的 [192 条结果](evidence/verification.json)。你可以从任意一种引擎开始。

[三分钟演示](https://raw.githubusercontent.com/liboyang0730/oceanseek-databridge/main/walkthrough.mp4) · [下载交互报告](https://raw.githubusercontent.com/liboyang0730/oceanseek-databridge/main/report.html) · [从空库复现](#从空库复现) · [一页说明](SUBMISSION.md)

## OceanSeek 已经提供哪些接入能力

[OceanSeek](https://github.com/oceanbase/oceanseek) 是 OceanBase AI 数据库的开源发行版。在 [OceanLake 的计算架构](https://www.oceanbase.com/product/oceanlake)中，同一批数据可以交给不同引擎加工。比如用 Spark 做批量转换，或让 Daft 在 Ray 上运行图文处理任务。OceanSeek 既能提供原始数据，也能接收计算结果，供应用继续用 SQL 查询。

| 你想做什么 | OceanSeek 已有能力 | 接入资料 |
|---|---|---|
| 让 Ray、Daft 或 Spark 处理库里的数据 | 支持 Arrow Flight SQL 列式传输，官方概览列出了 Spark、Daft、Ray 原生集成 | [OceanSeek 4.6.3 引擎集成](https://docs.oceanbase.com/oceanseek/V4.6.3-about-oceanseek) |
| 让 Spark、Daft 发现业务表 | 可以把内部 Catalog 的库表元数据同步到 Hive Metastore，供计算引擎发现和查询。同步的是表定义等元数据 | [Catalog 数据自动同步](https://www.oceanbase.com/docs/common-oceanseek-1000000007251185) |
| 从 Flink 写入宽表 | Flink 的 OBKV-HBase 连接器通过 Java 客户端把数据写入 OceanSeek | [Flink 连接器接入](https://docs.oceanbase.com/oceanseek/V4.6.3-ob-flink) |
| 在现有 Python 或 Java 作业中直接读写 SQL 表 | 通过 MySQL 兼容协议连接，读取图片、文字和 JSON，写回可用 SQL 计算距离的向量 | [本例表结构](schema.sql) · [查询与校验](fixture.py) |

**本仓库选择最后一条路径。** 四个示例都可以连接同一个 OceanSeek 业务库。Python 作业用 PyMySQL，Java 作业用 MySQL JDBC。读写适配代码随示例提供。这里实测的是这条 SQL 链路，Arrow Flight SQL、Hive Metastore 同步和 OBKV-HBase 连接器各有独立的部署要求。

## 选一个引擎看它怎样读、算、写

| 任务和代码入口 | 引擎如何处理 | 实库结果 |
|---|---|---|
| [Ray Data 2.61.0 · 批量提取特征](ray-data/) | 自定义 Datasource 按主键范围读取，`map_batches` 处理 Arrow 批次，再由 Datasink 写回 | [4 个分片分别读取 12、12、11、13 张](evidence/ray-data.json)，主键有空号，仍读全 48 张 |
| [Daft 0.7.26 · 只解码选中的图片](daft/) | DataFrame 先按类别筛选，再解码图片、读取 JSON 字段并对张量求均值，最后调用 `write_sink` | [全量写回 48 条](evidence/daft.json)。另一次读取 48 条后，[只处理并写回 12 张海岸图](evidence/daft-coast.json) |
| [Spark 3.5.9 · 批量统计与对账](spark/) | 在 `mapPartitions` 中分批读写，用 Spark SQL 按类别汇总，回库逐个主键比对向量 | [4 组分类统计](evidence/spark.json)，与 Ray、Daft 各核对 48 条，全部匹配 |
| [Flink 1.20.3 · 补齐漏算的图片](flink/) | 有界 DataStream 按主键分页，自定义 Sink 按联合主键更新，下一轮只读缺失项 | [先写 10 条](evidence/flink-partial.json)，[补 38 条](evidence/flink-complete.json)，[再跑 0 条](evidence/flink-incremental.json)，[重放 48 条](evidence/flink-replay.json)后仍是 48 条 |

这四个作业分别在单机执行，OceanSeek 独立部署。Ray 使用的 Arrow 批次是引擎内的数据格式。Daft 在本例中独立运行。Flink 演示有界补算，持续变更捕获和跨作业事务不在本次验证范围内。

## 跟着一张图片走一遍

![海岸图片的尺寸、中文说明和四个引擎的颜色向量对照](preview.png)

1. **从库里取图。** [源表](schema.sql) 的一行同时保存编号、类别、中文说明、PNG 原图（`MEDIUMBLOB`）和 JSON 元数据。[生成脚本](fixture.py) 故意在 1 到 57 之间留出空号，方便检查分片是否漏读。
2. **保留每个引擎的结果。** 四个引擎都计算宽高、说明字符数和平均 RGB。结果表用 `(engine, asset_id)` 作主键，颜色存为 `VECTOR(3)`。重跑 Daft 会更新自己的结果，Ray 的对应行仍可用于核对。
3. **用 SQL 检查差异。** 在[离线报告](https://raw.githubusercontent.com/liboyang0730/oceanseek-databridge/main/report.html)中打开 25 号图，查看四行结果与 Ray 的距离。连库时可执行 [compare-engines.sql](compare-engines.sql)，检查缺行、尺寸不一致或向量偏差。实测返回 0 行。仅在查询里隐藏 25 号图的 Daft 结果，查询就会报出该图只剩 3 个引擎。
4. **把结果交给应用。** 下方的 SQL 限定海岸类别和 JSON 来源，再按颜色向量的 L2 距离排序。在这批合成图中，最接近目标蓝色的是 1 号图。RGB 均值只反映颜色，相似度不代表画面内容相同。

离线报告使用实测快照，下载后直接用浏览器打开即可。页面不会连接数据库。

## 从空库复现

实测环境为 Python 3.12.10、JDK 17、Maven 3.9.9。下面使用 Bash 或 zsh，从仓库根目录运行。请先准备一个独立且为空的 OceanSeek 业务库。需要建表、读取、插入和更新权限，支持 JSON、VECTOR(3) 和 L2_DISTANCE。请通过终端环境或密钥管理工具设置以下五个变量，避免将凭据放入文件、命令参数和截图。

```text
OCEANSEEK_HOST       数据库主机
OCEANSEEK_PORT       SQL 端口
OCEANSEEK_USER       业务租户账户
OCEANSEEK_PASSWORD   账户密码
OCEANSEEK_DATABASE   独立演示库
```

### 1. 创建三个独立的 Python 环境，构建 Java 作业

```bash
set -e
for engine in ray-data daft spark; do
  python3.12 -m venv "$engine/.venv"
  "$engine/.venv/bin/python" -m pip install -r "$engine/requirements.txt"
done
ray-data/.venv/bin/python -m pip install -r requirements.txt
(cd flink && mvn clean package)
mkdir -p runs
```

### 2. 准备源图并运行四种引擎

```bash
ray-data/.venv/bin/python fixture.py seed > runs/seed.json
ray-data/.venv/bin/python ray-data/demo.py > runs/ray-data.json
daft/.venv/bin/python daft/demo.py > runs/daft.json
daft/.venv/bin/python daft/demo.py --category coast > runs/daft-coast.json
spark/.venv/bin/python spark/demo.py > runs/spark.json
jar=flink/target/oceanseek-flink.jar
java -jar "$jar" --page-size 4 --max-rows 10 > runs/flink-partial.json
java -jar "$jar" > runs/flink-complete.json
java -jar "$jar" > runs/flink-incremental.json
java -jar "$jar" --replay > runs/flink-replay.json
```

此次序让 Spark 能与两组已有结果比对。Flink 前三轮按缺失主键补齐，只有初始没有 Flink 结果时才会出现 10、38、0。重跑不会清空已有结果。输入内容变化后用 `--replay` 重算，源行删除和持续变更捕获不在本示例范围内。测试期间请保持源表稳定。

### 3. 核验与导出

```bash
ray-data/.venv/bin/python fixture.py verify > runs/verification.json
cat runs/verification.json
ray-data/.venv/bin/python report.py --runs runs
```

预期 `keys` 为 48，四个 `verified_rows` 均为 48，返回的海岸图编号按距离依次为 1、25、44、49、5。脚本检查主键集合、宽高、按 Unicode 码点计的标题长度，以及数据库中的向量与参考向量的 L2 距离是否小于 0.00012。参考均值保留 4 位小数。报告以两位小数显示颜色，校验不依赖显示值。

```sql
SELECT a.asset_id, a.caption,
       ROUND(L2_DISTANCE(r.feature,'[10,136,217]'),4) AS distance
FROM demo_assets a JOIN demo_results r ON a.asset_id=r.asset_id
WHERE r.engine='ray' AND a.category='coast'
  AND JSON_UNQUOTE(JSON_EXTRACT(a.metadata,'$.source'))='synthetic'
ORDER BY L2_DISTANCE(r.feature,'[10,136,217]'), a.asset_id
LIMIT 5;
```

只运行单引擎时可用 `fixture.py verify --engines ray` 等单独核验。`report.py` 要求四组齐全，最多导出 512 个合成样本。它会覆盖根目录的 `report.html`，省略 `--runs` 则只展示从库中核验的数据。只向它传入本次演示产生的可信 JSON，发布前检查报告内容。

## 离线测试和故障边界

按各子目录的 README 运行测试。Ray、Daft、Spark 使用本地测试数据，Flink 使用 H2 和实际的本地执行引擎。这些测试不验证 OceanSeek 的向量类型，实库结果单独保存在 [evidence](evidence/) 中。子目录中的 `*output.json` 是离线示例。

本次离线回归有 Ray 9 项、Daft 8 项、Spark 14 项和 Flink 2 项。覆盖主键有间断、重复写入、写入回执丢失、坏图、低位主键补缺和跨引擎差异等场景。写入按批提交，中断时前面已提交的批次仍存在。修复原因后重跑，依靠联合主键避免重复行。各作业不共享全局事务。
