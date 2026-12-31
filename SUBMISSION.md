# OceanSeek DataBridge｜一份图文数据，四种计算引擎

[项目与复现命令](README.md) · [三分钟演示](https://raw.githubusercontent.com/liboyang0730/oceanseek-databridge/main/walkthrough.mp4) · [核验结果](evidence/verification.json)

**问题**　团队用 Ray 和 Daft 加工图文，用 Spark 做批量分析，用 Flink 补算。换了执行引擎，怎样发现哪张图漏了、特征变了，或一次重跑把数据写了两遍？

**做法**　让四种引擎直接读写同一个 OceanSeek 业务库。源表每行包含一个不连续主键、PNG、中文说明、类别和 JSON 元数据。各引擎解码原图，按引擎名和图片主键写回尺寸、说明长度和三维颜色向量。独立脚本再从原图计算参考值。

| 运行时位置 | 如何验证 |
|---|---|
| [Ray 分片读写](ray-data/bridge.py) 与 [Daft 筛选](daft/oceanseek_daft.py) | 四个主键区间读全 48 张。Daft 全量后再筛选海岸类，只重写 12 条。 |
| [Spark 交叉核对](spark/spark_bridge.py) | 用库内距离函数逐个主键与 Ray、Daft 比较，两组各匹配 48 条。 |
| [Flink 补算](flink/src/main/java/demo/databridge/AssetJob.java) | 首轮只写 10 条，补齐 38 条，再跑写入 0 条。重放 48 条后仍只有 48 个 Flink 主键。 |
| [OceanSeek 检索](fixture.py) | 同时按类别、JSON 来源和向量距离查询。最接近目标蓝色的海岸图依次为 1、25、44、49、5。 |

**一分钟查看**　下载项目并打开 `report.html`。选中 25 号图，比对四行颜色和距离，再点「相似色检索」切换到第一名。页面使用已导出的实库快照，无需账号。

**从零复现**　按 README 准备空业务库、Python 3.12、JDK 17、Maven 和连接变量。运行 `fixture.py seed`，依次执行 Ray、Daft、Spark 和四轮 Flink，最后运行 `fixture.py verify` 和 `report.py --runs runs`。本次 OceanSeek 4.6.3.0 实测覆盖 48 个主键与 192 条结果。任何一组缺行、尺寸或说明长度不符、向量偏差超限都会导致核验失败。

**边界**　数据为合成图案。颜色距离只表示 RGB 均值接近。四个引擎在本机运行，Flink 按缺失主键分轮补算。项目没有测试集群吞吐或持续变更捕获。
