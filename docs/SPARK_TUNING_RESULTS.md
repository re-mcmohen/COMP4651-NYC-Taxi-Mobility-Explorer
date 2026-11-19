# Spark 参数与并行度实验

2026-11-19 在四台 EC2 上完成 **228 次正式实测**，其中 210 次测 Spark 清洗聚合，18 次复跑项目全链路。最明显的 Spark 优化是将双 worker 四倍负载的扫描分区上限调为 16 MiB，使清洗聚合减少 **27.5%**。单月使用同样的输入和 JDBC 路数时，关闭 AQE 让清洗聚合快约 **4%–6%**，全链路中位数只变化约 **0.2–0.4 s**。

[全部原始数据与图表](evidence/aws-spark-tuning-20261119/README.md)

## 单月端到端复测

每组 3 次，全部重新启动 Spark 应用。表中为各指标中位数，括号内为端到端的最小值至最大值。

| Worker | Spark 配置 | 清洗聚合 | JDBC | 数据库核对与发布 | 端到端 |
| --- | --- | ---: | ---: | ---: | ---: |
| 2 | 基线 | 15.39 s | 9.54 s | 15.62 s | 53.21 s（52.76–53.69） |
| 2 | 关闭 AQE | **14.47 s** | 9.59 s | 15.44 s | **52.82 s（52.15–54.09）** |
| 2 | Shuffle 4 | 15.46 s | 9.48 s | 16.39 s | 53.85 s（53.55–54.55） |
| 3 | 基线 | 14.08 s | 9.48 s | 15.34 s | **51.54 s（50.54–52.31）** |
| 3 | 关闭 AQE | **13.46 s** | 9.56 s | 16.22 s | 51.73 s（50.46–52.19） |
| 3 | AQE 合并目标 4 MiB | 14.22 s | 9.62 s | 16.59 s | 52.36 s（51.88–52.87） |

关闭 AQE 后，双 worker 的清洗聚合减少 **6.0%**，端到端减少 **0.7%**。三 worker 的清洗聚合减少 **4.3%**，端到端增加 **0.4%**。端到端实测范围有明显重叠。单月运行的 JDBC 和数据库核对发布合计中位耗时约 25–26 秒，约占全链路一半。16 MiB 的明显收益出现在四倍重放的 Spark 阶段，单月和四倍重放的建议分别依据各自的实测。

![候选在完整流水线上的三次重复测量](evidence/aws-spark-tuning-20261119/spark-pipeline.png)

## Spark 配置筛选

固定相同的 Parquet 文件、清洗规则和 executor 布局，两轮工作负载的表现不同。单月沿用默认扫描上限表现较好。四倍重放时，双 worker 把扫描上限设为 16 MiB，清洗聚合从 **15.96 s 降至 11.57 s**，耗时减少 **27.5%**，输入吞吐约从 74 万升至 103 万行/秒；三 worker 在相同修改下从 7.94 s 变为 8.22 s。

![16 个 Spark SQL 配置在两种数据量和两种并发规模下的耗时中位数](evidence/aws-spark-tuning-20261119/spark-parameters.png)

| 四倍重放的扫描上限 | 实际扫描任务数，双 / 三 worker | 双 worker 中位耗时 | 三 worker 中位耗时 |
| --- | ---: | ---: | ---: |
| 128 MiB（基线） | 5 / 6 | 15.96 s | 7.94 s |
| 32 MiB | 20 / 20 | 11.99 s | 8.64 s |
| 16 MiB | 33 / 33 | **11.57 s** | 8.22 s |
| 8 MiB | 96 / 96 | 12.73 s | 9.18 s |
| 4 MiB | 96 / 96 | 13.08 s | 8.56 s |

双 worker 的基线有 5 个扫描任务和 4 个并发槽，至少一个任务会落到后一波。16 MiB 让更多较小任务分摊负载，扫描和分类阶段从 6.95 s 降到 5.15 s，清洗缓存物化从 7.40 s 降到 5.22 s，聚合基本持平。三 worker 基线的 6 个扫描任务可同时运行，继续将分区切细带来的收益有限。双 worker 从 33 个切到 96 个扫描任务时，事件日志记录的全量成功任务数从 194 个增到 509 个，算上校验 action；这是分区更细后带来的任务开销。

Shuffle 2、4、8、12、24、48 对应聚合阶段分别有 3、5、9、13、25、49 个任务实际读取 shuffle，其中包含末尾的计数任务。以双 worker 单月为例，shuffle 从 8 增至 48 后，清洗聚合从 3.28 s 变为 3.70 s。AQE 默认开启时，此管道聚合阶段仍有 9 个读 shuffle 的任务。关闭 AQE 后，单月全应用成功任务数中位数从双 worker 的 49 降到 40，三 worker 的 59 降到 46，筛选耗时分别从 3.28 s 到 3.22 s、从 2.62 s 到 2.39 s。每组耗时范围仍有重叠。

## Executor 内存与布局

| Worker | 每台 executor 布局 | 单月清洗聚合 | 四倍重放清洗聚合 |
| --- | --- | ---: | ---: |
| 2 | 1 个 2 核 / 1 GiB | 3.28 s | 15.96 s |
| 2 | 1 个 2 核 / 2 GiB | 4.09 s | 16.61 s |
| 3 | 1 个 2 核 / 1 GiB | 2.62 s | 7.94 s |
| 3 | 1 个 2 核 / 2 GiB | 3.27 s | 9.04 s |
| 3 | 2 个 1 核 / 1 GiB | 4.20 s | 10.28 s |

增加 heap 在这批实验中没有缩短计算时间。固定三 worker 每台共 2 核与 2 GiB，双 executor 布局的中位耗时比单 executor 长。两者有相同的扫描并发峰值 6，baseline 任务中的 Spark disk spill 指标均为零。1 GiB 基线取自前半段 SQL 筛选，两个 2 GiB 总堆布局在后半段交错测试，各阶段的 JVM 运行时长和 EC2 负载可能有所不同。

## 实验设计

本轮在四台同一可用区的 `t2.medium` EC2 上运行 Spark Standalone 4.0.1。两台参与计算时有 4 个 executor 核，三台有 6 个，实际执行主机和每台主机的 executor 由 Spark 事件日志核验。control 持续提供 master、driver、NFS 和 PostGIS。上一轮的原文件与 JDBC 实验单独保存。[数据布局与 JDBC 实验](AWS_SCALING_FOLLOWUP.md)

| 因素 | 基线 | 测试值 |
| --- | --- | --- |
| `spark.sql.files.maxPartitionBytes` | 128 MiB | 4、8、16、32 MiB |
| `spark.sql.shuffle.partitions` | 8 | 2、4、6、12、24、48 |
| AQE | 开启，默认合并策略 | 关闭 AQE、只关闭合并、以 4 MiB 为合并目标并关闭 parallelism-first |
| 联合配置 | 默认扫描与 shuffle | 8 MiB + shuffle 12，16 MiB + 禁止 AQE 合并 |
| Executor heap | 每台 1 个 2 核、1 GiB executor | 每台 1 个 2 核、2 GiB executor |
| 三 worker 的 executor 布局 | 每台 1 个 2 核、2 GiB executor | 每台 2 个 1 核、1 GiB executor |

`spark.sql.files.openCostInBytes` 固定为 4 MiB。读文件上限是 Spark 打包文件分区的参数，实际扫描任务数从事件日志中数出。Shuffle 分区是配置的初始值。实际读取 shuffle 的任务数来自聚合阶段，包括物化输出行数所用的后续计数任务。[Spark 4.0.1 SQL 调优文档](https://spark.apache.org/docs/4.0.1/sql-performance-tuning.html)

**筛选。** 双、三 worker 各运行 16 个 SQL 配置，分别处理 2,964,624 条单月输入和同月的四份逻辑副本。两种数据均使用上一轮验证的 24 份 Snappy 分片。四倍重放保留重复行，增加扫描与聚合输入量，小时/区域键数保持原样。每个 Spark 应用先预热两种数据，再按固定随机种子交错执行配置。每个配置、规模和 worker 数正式测三次，各轮清除 Spark DataFrame 缓存。计时包含读取、分类、清洗缓存和聚合物化，排除 JVM 启动和核对输出所用的校验查询。

**端到端复测。** 按单月筛选的中位耗时为双、三 worker 各选两种候选，与各自基线进行独立复测。每次启动新 Spark 应用，运行项目实际流水线，包含 Parquet 写出、JDBC 写入、数据库核对和发布。两种 worker 数分别固定 4 路和 6 路 JDBC，比较 Spark 配置时控制此变量。每次从新的流水线进程开始，并在专用测试数据库中恢复相同的初始表状态，计时排除清理测试表。

**验证。** 筛选时每轮核对实际 worker 和 executor 布局、读入与有效行数、各拒绝原因、聚合组数、距离与车费总和。全链路使用项目原有的 staging 分组核对和事务发布。扫描并发峰值按实际读取数据且时间区间重叠至少 100 ms 的任务计算。图表展示中位数，误差线表示三次实测的最小值至最大值。不同 worker 数增加了总算力。EC2 为突发型实例，操作系统和 NFS 缓存自然预热。Executor 布局放在 SQL 筛选之后单独跑，其对比也受测量时间段的影响。

## 复测

按[上轮部署和输入准备](AWS_SCALING_FOLLOWUP.md#复测入口)建立一台 control 与三台 worker 及共享数据。使用测试 EC2 和测试 PostGIS。全链路脚本会创建名为 `taxi_spark_tuning` 的专用数据库，并在下一轮开始前重置该库的实验表。

```bash
trial() {
  ./dc run --rm etl python -m benchmarks.run_spark_tuning screen "$@"
}
trial 2 1 --pilot
trial 2 1
trial 3 1
trial 3 2
trial 2 2
trial 2 3
trial 3 3
for repeat in 1 2 3; do
  trial 2 "$repeat" --layout 2c-2g
  trial 3 "$repeat" --layout 2c-2g
  trial 3 "$repeat" --layout 1c-1g
done
./dc run --rm etl python -m benchmarks.run_spark_tuning end-to-end
./dc run --rm etl python -m benchmarks.summarize_spark_tuning results/spark-tuning \
  --events /project/data/shared/events-spark-tuning
```

Spark 原始事件独立保存在共享目录 `events-spark-tuning/`。逐轮 CSV 和生产流水线报告保存在 `results/spark-tuning/`。重跑已完成的试验轮次时，脚本依据所记录的配置和重复编号跳过该轮。
