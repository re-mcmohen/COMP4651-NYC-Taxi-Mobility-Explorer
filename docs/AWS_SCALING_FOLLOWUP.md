# Spark 双、三 worker 扩展实验

2026-11-19 在四台 EC2 上完成 36 次正式测量。对单月负载，原配置从双 worker 增加到三 worker，清洗聚合快了 1.30 s，端到端则从 62.62 s 变为 63.43 s。重写输入并增加 JDBC 写入并发后，双 worker 和三 worker 的端到端耗时分别比各自原配置少 **6.9%** 和 **10.8%**。四倍重放时，原格式在双→三 worker 的清洗聚合加速达到 **1.19 倍**。

[逐次计时和证据](evidence/aws-scaling-20261119/README.md) · [统计结果](evidence/aws-scaling-20261119/summary.json)

![EC2 上的 Spark 扩展曲线，误差线为三次测量的最小值至最大值](evidence/aws-scaling-20261119/scaling.png)

## 单月端到端

每格为三次测量的中位数。括号内为端到端的最小值至最大值，时间单位为秒。

| Worker | 输入与 JDBC 配置 | 扫描并发峰值 | 清洗聚合 | JDBC 写入 | 端到端 |
| --- | --- | ---: | ---: | ---: | ---: |
| 1 | 原始文件，2 路 | 2 | 18.34 | 15.60 | 69.56（68.04–69.91） |
| 1 | 24 份 Snappy，2 路 | 2 | 17.01 | 12.36 | 64.66（61.98–67.02） |
| 2 | 原始文件，2 路 | 3 | 15.73 | 13.83 | 62.62（62.17–65.41） |
| 2 | 24 份 Snappy，2 路 | 4 | 15.00 | 11.49 | 59.37（59.00–61.45） |
| 2 | 24 份 Snappy，最多 4 路 | 4 | 15.29 | 9.58 | **58.28（57.88–59.57）** |
| 3 | 原始文件，2 路 | 3 | 14.43 | 16.73 | 63.43（62.65–63.90） |
| 3 | 24 份 Snappy，2 路 | 6 | 14.38 | 12.06 | 60.06（58.18–62.20） |
| 3 | 24 份 Snappy，最多 6 路 | 6 | 14.03 | 9.63 | **56.56（56.36–56.97）** |

原文件的清洗聚合从 1→2→3 worker 依次为 **18.34→15.73→14.43 s**。双与三 worker 都只有三个真正读到行的扫描任务，三 worker 的六个核在这一阶段只用到三路。分片后这个峰值提高到双 worker 的四路和三 worker 的六路。三 worker 使用两路 JDBC 的对照中，增加扫描并发只把清洗聚合中位数从 14.43 s 移到 14.38 s，两组的实测区间重叠。

固定分片输入，只增加 JDBC 写入并发，双 worker 的写入阶段从 **11.49 s 降到 9.58 s**，三 worker 从 **12.06 s 降到 9.63 s**。对应端到端分别减少 1.09 s 和 3.50 s。最优配置的双 worker 吞吐约 5.09 万输入行/秒，三 worker 约 5.24 万输入行/秒，第三台 worker 在这两个已调优配置间又缩短了 1.72 s。PostgreSQL 校验与发布仍占约 20 s。

一次性的分片写入与逐批读回校验中位数为 **2.29 s**，含源文件校验、复制和创建重放链接的完整准备为 2.48 s。这些时间单独测量。分片共 62.71 MB，原文件为 49.96 MB。单月重复刷新可复用分片，若每批重新转换，需要将准备成本计入收益。

## 四倍重放

固定 11,858,496 条逻辑输入，只测 Spark 清洗聚合。

| 输入格式 | 双 worker | 三 worker | 2→3 加速 | 输入吞吐，双→三 worker |
| --- | ---: | ---: | ---: | ---: |
| 原始 ZSTD | 24.67 s（23.64–24.83） | 20.75 s（20.71–21.08） | **1.19×** | 48.1→57.1 万行/秒 |
| 分片 Snappy | 27.38 s（27.29–27.62） | 20.33 s（20.01–21.96） | **1.35×** | 43.3→58.3 万行/秒 |

原始格式下，从双 worker 到三 worker，扫描从四路提高到六路，计算阶段耗时减少 15.9%。分片配置的 2→3 差距更大，其中也包含双 worker 分片比原始格式慢 11.0% 的影响。三 worker 下两种格式的范围重叠，因此更大的相对扩展倍数不足以证明分片格式在这个负载上更快。

24 次全链路均通过原有明细与 staging 聚合校验。以当日双 worker 原格式批次为参考，另将 24 个已发布批次逐一对齐所有 73,902 个小时/区域组，行程数、距离和车费的对比均通过。12 次重放的分类计数、有效记录、聚合组数与总计一致。36 次的实际执行主机数都与试验配置相符。[数据库核对结果](evidence/aws-scaling-20261119/published_checks.json)

## 实验设计

前一轮在单月 NYC TLC 数据上测得 1→2 worker 后，清洗加聚合中位耗时由 19.62 s 降至 16.64 s，端到端由 70.24 s 降至 61.99 s。本轮重跑当日基线，用同一批次内的结果计算加速比。[上一轮结果](AWS_EXPERIMENT_RESULTS.md)

四台 EC2 均为 `t2.medium`，各有 2 vCPU、4 GiB 内存、30 GiB 系统盘，位于 `us-east-1d`，运行 Ubuntu 24.04.5 LTS。控制节点运行 Spark 4.0.1 master、driver、PostGIS 和 NFS。三个 worker 都保持注册，Spark 为每个参与本次应用的 worker 分配一个 2 核、1 GiB executor。应用分别限用 2、4、6 核，并根据 Spark 事件日志核对实际执行成功任务的主机数。

| 工作负载 | 参与 worker | 对照 |
| --- | --- | --- |
| 2024 年 1 月全链路 | 1、2、3 | 原始 Parquet，2 路 JDBC |
| 同一月份全链路 | 1、2、3 | 24 份重写 Parquet，2 路 JDBC |
| 同一月份全链路 | 2、3 | 24 份重写 Parquet，分别最多 4、6 路 JDBC |
| 同月数据四倍重放，仅清洗与聚合 | 2、3 | 原始格式与 24 份重写格式，各重放四次 |

每次全链路使用 2,964,624 条原始记录，保留 2,870,059 条，产出 73,902 条小时与区域聚合。原文件是 ZSTD 压缩，含 3 个 row group。重写将相同的记录按源文件顺序切成 24 份 Snappy 文件。准备程序逐批读回并比较全部字段，保留重复记录。重写同时改变文件布局与 codec，比较两者的耗时衡量的是整体配置效果。扫描任务的并发峰值按实际读到行、且运行区间重叠至少 100 ms 的任务计算，过滤调度和完成时间戳的短暂重叠。[Spark 4.0.1 文件分区配置](https://spark.apache.org/docs/4.0.1/sql-performance-tuning.html#tuning-partitions)

四倍负载使用同月数据的四份逻辑副本，共 11,858,496 条输入。保留重复行使清洗、扫描和计数工作量扩大，但独立小时与区域键数量不变。该实验维持原清洗聚合逻辑与缓存步骤，计时到统计结果物化为止，包含 Parquet 读取，排除 Spark 启动和任何落盘或写库。四份副本使用硬链接，物理页缓存可以复用。

全链路计时从准备数据库 staging 表前开始，到校验与事务发布结束。清洗聚合计时包含 Spark 读取输入和结果物化，吞吐按原始输入条数除以对应阶段耗时。各轮写入独立 dataset ID，数据库随实验增长。每种配置正式运行三次，另有三 worker 完整链路预热。每次启动新 JVM，配置顺序采用正序、反序和轮转，操作系统、NFS 与数据库缓存自然预热。图中的区间为三次实测的最小值至最大值。三台 worker 来自同一个同规格池，各次双 worker 作业未固定具体主机。本轮未采集 T2 CPU credit 余额，NFS 和 PostGIS 一直共用 control。

## 复测入口

使用 [EC2 部署说明](deployment_ec2.md) 部署一台 control 与三台 worker。在 NFS 服务器上向三个 worker 的私网 IP 导出共享目录，保留 `root_squash`。各 worker 挂载同一个共享目录。让 ETL driver 和 worker 容器以同一个有用户名的非 root UID/GID 运行，并让该 UID 拥有共享数据及实验工作目录的写权限。实验目录 `/project/data/shared` 应挂载到同一 NFS 数据源。

在 control 的项目目录运行以下命令。这里的 `./dc` 为该目录的 AWS Compose 启动脚本。

```bash
./dc run --rm etl python -m benchmarks.run_scaling prepare data/raw/yellow_tripdata_2024-01.parquet
./dc run --rm etl python -m benchmarks.run_scaling trial 3 split-jdbc --warmup
for pass in 1 2 3; do
  ./dc run --rm etl python -m benchmarks.run_scaling suite --round "$pass"
  ./dc run --rm etl python -m benchmarks.run_scaling suite --replay --round "$pass"
done
./dc run --rm etl python -m benchmarks.summarize_scaling results/scaling --check-postgres
```

输入准备需要一个新的共享实验目录。正式矩阵续跑时会跳过 CSV 中对应工作负载、worker 数、配置和重复编号均已校验的记录。脚本与这轮结果独立于应用的默认 ETL，如果要切换生产输入和 JDBC 路数，可向现有流水线提供分片目录和相应的 `JDBC_PARTITIONS`。
