# AWS 分布式实验结果与 PPT 素材

实验日期：2026-11-15，UTC+8。本页为真实 EC2 运行结果；原始文件已下载并校验，不是预期数值。

## 1. 已完成什么

- 3 台真实 EC2 上的 Spark Standalone → PostGIS → Streamlit 完整链路。
- 全月输入 **2,964,624** 条，保留 **2,870,059** 条有效行程，与本地同一清洗规则的结果一致。
- 单/双 worker 各 3 次正式测量，另各 1 次成功预热；预热不计入统计。
- 6 次正式运行均通过流水线核对和实际 task 主机验证。
- 云端 SQL 共 240 条计时，结果一致性检查全部通过。
- 真实数据库上的应用交互测试通过；浏览器实际检查四个页签，并等待地图/图表完成渲染。
- CSV、配置、原始事件、图表、截图和录屏已保存。PPT 和课程提交尚未执行。

## 2. 实际环境

| 角色 | Instance ID | 实验时公网 IP | 私网 IP |
| --- | --- | --- | --- |
| control | `i-08e06423e3d6823a4` | `54.209.199.224` | `172.31.36.121` |
| worker-1 | `i-003c6ec685a053fd8` | `3.93.55.73` | `172.31.33.56` |
| worker-2 | `i-0dcf9143776c77f4e` | `54.81.75.199` | `172.31.45.199` |

三台均为 t2.medium（2 vCPU / 4 GiB）、30 GiB gp3、Ubuntu 24.04.5 LTS x86_64，位于 `us-east-1a`。control 承载 master、driver、PostGIS、NFS 和应用，不运行 worker；另两台各运行一个 worker。

Spark 4.0.1、Python 3.13.7（容器）、Java 17、Docker 29.9.3、Compose v5.7.1。三台 ETL 镜像 ID 相同：

```text
sha256:6d0e2afd412027f1652c5bf0eb0dceb77a103cd999b881f139de3b657e52bb5c
```

每 executor 配置 2 核 / 1 GiB heap；worker 注册 2 GiB 内存；driver heap 配置 1 GiB。单/双 worker 总 executor 核数为 2/4，shuffle/JDBC 分区为 8/2。共享存储为 control 自建 NFS；两个客户端采用 `actimeo=0,lookupcache=none`。

## 3. 实验 A：1 worker 与 2 workers

使用同一份全月输入、配置、存储与数据库。正式顺序为 **1、2、2、1、1、2**，每次新建 Spark 应用。表中各阶段分别取三次中位数；图中误差线为 min–max，不是置信区间。

| 指标 | 1 worker / 2 核 | 2 workers / 4 核 |
| --- | --- | --- |
| 清洗聚合，含输入 I/O | **19.620 s** | **16.641 s** |
| 清洗聚合 min–max | 19.590–20.083 s | 16.497–16.968 s |
| 启动至校验发布 | **70.237 s** | **61.993 s** |
| Spark 启动 | 8.406 s | 8.553 s |
| Parquet 写出 | 5.842 s | 4.774 s |
| JDBC 写出 | 15.722 s | 13.824 s |
| 校验与发布 | 20.424 s | 18.536 s |

清洗聚合 **1.179 倍加速**，耗时减少 **15.2%**；相对理想双倍资源的并行效率约 **58.95%**。端到端耗时减少约 **11.7%**。各阶段中位数之和不必等于端到端中位数。

启动、control 上的数据库核对发布，以及共享存储/网络开销限制了端到端收益。这是结合分阶段记录的解释，不是额外的因果隔离实验。不能宣称线性扩展。

“启动至发布”不包含最初 Python 导入、输入校验和计算、最后 ANALYZE、报告输出和 JVM 退出；完整进程 wall time另存在 CSV，不混用两种计时边界。

依据：[原始 CSV](evidence/aws-20261115/cluster_runs.csv)、[汇总](evidence/aws-20261115/cluster_summary.json)。

![节点扩展结果](evidence/aws-20261115/figures/cluster_scaling.png)

## 4. 真实跨机执行证据

最后一次正式双 worker 作业 `20261115T073055018280Z` 中：

| 执行主机 | 成功 task 数 |
| --- | --- |
| worker-1：172.31.33.56 | **28** |
| worker-2：172.31.45.199 | **28** |

同一作业确实在两台独立 EC2 上执行，不只是注册两个 worker。task 数相等不代表 CPU 负载或耗时完全相等，不能替代负载均衡测量。

依据：[原始 task 主机证据](evidence/aws-20261115/trials/20261115T073055018280Z/worker_evidence.json)。

![任务主机分布](evidence/aws-20261115/figures/worker_tasks.png)

## 5. 实验 B：云端明细与预聚合查询

使用最后成功发布的全月批次，共 **2,870,059** 条有效行程。三种时间范围 × 全区域/固定区域 × 两种实现 × 20 次，合计 **240 条**正式计时，全部正确；每组另预热 3 次。

全区域条件的 p50，单位 ms：

| 范围 | 明细 GROUP BY | 预聚合 SUM | 延迟比值 |
| --- | --- | --- | --- |
| 1 月 1 日 12:00–13:00 | 2.095 | 0.655 | 3.20 倍 |
| 1 月 1 日全天 | 48.619 | 2.991 | 16.26 倍 |
| 整个 1 月 | **1,970.211** | **74.655** | **26.39 倍** |

同一云端数据库、同一批次、同一连接方式，计时含执行和完整结果读取。数据库自然预热，绕过 Streamlit 缓存。p95 在汇总中，20 次采样只描述当前条件，不推断稳定生产尾延迟。

此收益来自预聚合，与增加 Spark worker 是不同实验。数据库物理表还保留各轮历史批次；查询始终按本轮 dataset_id 过滤，不将全表大小称为单批次存储成本。

依据：[查询 CSV](evidence/aws-20261115/query_runs.csv)、[查询汇总](evidence/aws-20261115/query_summary.md)。

![云端查询结果](evidence/aws-20261115/figures/query_latency.png)

## 6. PPT 可以直接使用什么

| 成员 | 素材与讲解 |
| --- | --- |
| B | 全月输入/有效数量、数据单位和限制、地图截图 |
| A | 三机拓扑、master 截图、task 主机图、应用截图 |
| C | 节点对比图、查询图、测试条件、中位数与波动 |
| D | 启动/发布开销、共享存储与数据库单点、预聚合的存储和刷新代价 |

可用于 slides 的表述：

> We deployed the application on three EC2 instances, with Spark tasks verified on two separate worker hosts.
>
> Increasing workers from one to two reduced median cleaning and aggregation time from 19.62 s to 16.64 s, a 1.18x speedup on a fixed full-month dataset.
>
> Hourly pre-aggregation reduced median whole-month query latency from 1,970 ms to 74.7 ms on the EC2 database, a 26.39x improvement under warm-cache conditions.

不要把 1.18 倍写成“耗时减少 18%”，对应耗时减少约 15.2%；不要把 26.39 倍写成 Spark 节点扩展收益。

## 7. 文件位置

团队共享的[轻量快照](evidence/aws-20261115/README.md)包含三张结果图、CSV、正式 trial 证据与截图：

- [集群页面](evidence/aws-20261115/browser/01-spark-master.png)
- [地图与趋势](evidence/aws-20261115/browser/02-map-and-time.png)
- [区域比较](evidence/aws-20261115/browser/03-zone-comparison.png)
- [附近查询](evidence/aws-20261115/browser/04-nearby-times-square.png)
- [实验结果页面](evidence/aws-20261115/browser/05-measured-performance.png)
- [云端演示录像](evidence/aws-20261115/demo.webm)

本地完整文件位于 `results/aws-20261115/`：`aws-evidence.tar.gz`、`raw/`、`environment/`、`browser/` 和 `demo.webm`。完整原始包 SHA-256：

```text
1bc0ec8cd143ac385bc24af35a86deccda14cf1623f8d9876eef4873dd6e5412
```

两次全月预热因 NFS 目录缓存导致写出失败；调整挂载后重新从预热开始。失败记录保留在完整包中，不计入正式 CSV 或图表。

## 8. 限制与状态

- 仅三个同 AZ 的 t2.medium、两个 worker 数、一个月份、每组三次，不外推为大集群结论。
- T2 为突发型，未通过 CloudWatch API采集或控制 CPU credits；OS/NFS/数据库缓存与后台活动未完全隔离。
- NFS、driver 与数据库共用 control，存在单点；没有故障恢复、跨 AZ 或并发用户容量实验。
- 各轮独立 dataset_id 使数据库增长；交替顺序减轻时间偏差，但没有消除全部状态影响。
- Windows 单机和 EC2 结果分开保存，不将跨环境差异全部归因于分布式。
- 查询图生成器在测量后修正了说明文字，CSV 未改写，Spark/SQL 业务逻辑未因此改变。

本机建立或恢复 SSH 隧道：

```powershell
.\scripts\cloud_tunnel.ps1
```

打开 [EC2 应用的本机入口](http://127.0.0.1:18501)。它连接 EC2 数据库，不是原 8501 端口的本地应用。control 停机或隧道关闭后入口不可用；实例重启公网 IP 可能变化，可用 `-ControlAddress` 指定新地址。

实验收尾时的节点状态见[交接记录](evidence/aws-20261115/handoff_status.json)。control 保留供演示；两台 worker 的服务已停止且系统已接受关机请求，SSH 随后无法建立会话；未通过 AWS API查询最终 Stopped 状态。旧的密钥不匹配实例未被本次操作修改。演示结束后应停止 control，EBS 等仍可能计费，实际实例状态和账单以 AWS 控制台为准。
