# OceanSeek DataBridge｜多模态数据桥

**一份图文数据，四种计算引擎。** 如果把同一张图片交给 Ray Data、Daft、Spark 和 Flink，四份结果能逐条对上吗？这里有一套可复现的演示，覆盖数据库读取、图像处理、结果写回和相似色检索。

[三分钟演示](https://raw.githubusercontent.com/liboyang0730/oceanseek-databridge/main/walkthrough.mp4) · [一页说明](SUBMISSION.md) · [下载离线报告](https://raw.githubusercontent.com/liboyang0730/oceanseek-databridge/main/report.html) · [运行记录](evidence/)

![同一张海岸图片的尺寸、中文说明和四个引擎的向量对照](preview.png)

下载项目后直接在浏览器打开 `report.html`，不需要数据库账号。选择海岸、城市、山林或夜空，再点开一张源图。表格最后一列是 OceanSeek 对各引擎结果和 Ray 结果计算的 L2 距离。点击「相似色检索」中的编号可以回到对应图片。页面展示实测快照，浏览时不发网络请求。

## 数据怎么走

1. [fixture.py](fixture.py) 生成 48 张 RGB PNG，主键从 1 到 57，刻意留有空号。OceanSeek 的 [demo_assets](schema.sql) 把原图、中文标题、类别和 JSON 元数据保存在同一行。
2. 四个示例使用各自的读写接口和执行引擎。它们把宽高、标题长度和 RGB 均值写入 `demo_results`，以 `(engine, asset_id)` 为主键。重复处理会更新同一条结果。原图和标题留在源表。
3. 核验脚本从原图独立计算参考值，按主键检查结果，最后执行带类别、JSON 来源和向量距离的查询。

| 示例 | 主要接口 | OceanSeek 4.6.3.0 实测 |
|---|---|---|
| [Ray Data 2.61.0](ray-data/) | Datasource、map_batches、Datasink | 4 个范围读取 12、12、11、13 条，写回并回读 48 条 |
| [Daft 0.7.26](daft/) | DataSource、DataFrame、DataSink | 全量写入 48 条，另一次读取 48 条、按海岸类别过滤后写入 12 条 |
| [Spark 3.5.9](spark/) | mapPartitions、Spark SQL | 4 组分类聚合，分别与 Ray 和 Daft 的 48 个主键对照，全部匹配 |
| [Flink 1.20.3](flink/) | DataStream、JDBC 分页、自定义 Sink | 限量、补齐、再运行、重放分别写入 10、38、0、48 条 |

这里使用自定义示例代码和 OceanSeek 的 MySQL 兼容连接。四种引擎均在单机运行，数据库独立部署。数据为程序生成的测试图案。RGB 向量只描述平均颜色，无法表达图片语义。结果不代表集群性能，也不代表官方连接器支持范围。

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
