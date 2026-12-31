# OceanSeek DataBridge｜多模态数据桥 · Flink

这个示例用 Apache Flink DataStream 定期补齐缺失的图文特征。每次启动处理一个有上界的批次，处理完即退出。已写入 OceanSeek 的结果主键记录了进度，下一次启动可以继续处理剩余的图片。

## 不连接 OceanSeek，先跑本地测试

使用 JDK 17 和 Maven 3.9，在当前目录执行以下命令。

```bash
mvn clean package
java -jar target/oceanseek-flink.jar --help
```

构建使用 Apache Flink 1.20.3、MySQL Connector/J 8.4.0、Jackson 2.18.6 和 Maven Shade 3.6.0。生成的 JAR 已包含本地运行所需依赖，无需另建 Flink 集群。只跑测试可以执行 `mvn test`。

两个集成测试都在 JVM 中实际启动本地 Flink 引擎。H2 2.3.232 使用 MySQL 兼容模式，以文本列保存向量参数。第一个测试覆盖空表、间断主键、单轮限量、追加、低位补缺、最大 BIGINT、重放和其他引擎的结果隔离。第二个测试使用损坏的 PNG 制造一次失败，修复后检查只处理了缺失的一条。OceanSeek 的向量列与检索需要连接真实实例验证。

## 分轮验证

按项目说明设置 `OCEANSEEK_HOST`、`OCEANSEEK_PORT`、`OCEANSEEK_USER`、`OCEANSEEK_PASSWORD`、`OCEANSEEK_DATABASE`。使用独立演示库。数据准备脚本使用 Python、PyMySQL 和 Pillow，Flink 作业本身只需要 Java 17。作业读取两张表，向 `demo_results` 插入或更新数据。

先在空的演示库生成 48 条样本。以下命令均在 `flink/` 目录运行。

```bash
python ../fixture.py seed --count 48
java -jar target/oceanseek-flink.jar --page-size 4 --max-rows 10
java -jar target/oceanseek-flink.jar
java -jar target/oceanseek-flink.jar
java -jar target/oceanseek-flink.jar --replay
python ../fixture.py verify --engines flink
```

| 操作 | 本轮写入 | 仍缺结果 |
| --- | ---: | ---: |
| 限制本轮最多处理 10 条 | 10 | 38 |
| 按默认增量模式继续 | 38 | 0 |
| 输入没变化，再次启动 | 0 | 0 |
| 指定 `--replay` 重算全部 | 48 | 0 |

`--page-size` 是每次 JDBC 分页查询的行数上限，默认为 32。`--max-rows` 限制本轮任务总量。程序成功时向标准输出写入一行 JSON。以首次限量运行为例，主键有间断，48 条输入对应的最大主键为 57。

```json
{"engine":"flink","upper_asset_id":57,"replay":false,"read_count":10,"written_count":10,"remaining_count":38}
```

`read_count` 是 Flink 读取的输入行数。`written_count` 是成功写入的逻辑记录数，同一主键重放仍按一条计算。`remaining_count` 是本轮主键上界内仍缺少 Flink 结果的行数。

### 再追加 12 条

以下步骤会将样本总量从 48 增至 60。用于跨引擎比较时，其他引擎也需要重新运行。

```bash
python ../fixture.py seed --count 60
java -jar target/oceanseek-flink.jar
python ../fixture.py verify --engines flink
```

本轮预期只处理新增的 12 条。校验脚本会逐条核对主键、宽高、说明文字长度、RGB 特征，并用 OceanSeek 的 `L2_DISTANCE` 检索相近的海岸图片。

## 处理方式与适用范围

1. 作业启动时记录 `MAX(asset_id)`。按正整数主键升序分页，使用 `NOT EXISTS` 排除已有 `engine='flink'` 结果的主键。某条旧结果丢失，或者新插入的编号小于上次最大编号，下一轮也能找到。
2. Flink 按 `asset_id` 执行 `keyBy`。转换算子解码 RGB PNG，分别统计原图三个通道的均值，保留四位小数。文字按 Unicode 码点计数。分类、长度和来源写入 `result`。
3. Sink 使用参数化 SQL 将 `[R,G,B]` 写入 `VECTOR(3)`，按 `(engine, asset_id)` 执行 UPSERT。每条记录独立提交。失败后修复输入或连接，再次执行相同命令。数据库已有的结果会保留。
4. 默认模式只补缺。修改已有主键的图片或说明后，用 `--replay` 刷新结果。此时再加 `--max-rows` 会始终从最小主键开始重放。

这是有界增量读取。它不订阅 CDC，不传播源表删除，也不提供 Flink checkpoint 或分布式事务保证。示例使用单并行度，运行期间应保持当前上界内的输入稳定，避免并发启动多个同名写入作业。

参见 [Flink DataStream API 概览](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/overview/)。
