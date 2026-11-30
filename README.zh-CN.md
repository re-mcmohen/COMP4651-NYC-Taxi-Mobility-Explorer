# NYC Taxi Mobility Explorer

[English](README.md) | 简体中文

这是 COMP4651 小组项目。我们用 NYC TLC 的 2024 年 1 月黄出租车数据，查看不同时段和区域的上车分布。页面可以按日期和小时筛选、比较两个区域，也可以查询某个地点附近的出租车区域。附近查询返回的是命中区域内的全部行程统计，因为原始记录只提供区域编号。

## 运行

Windows 上安装 Git 和 Python 3.13，在仓库根目录运行：

```powershell
python scripts/bootstrap_windows.py
.\scripts\taxi.ps1 setup
.\scripts\taxi.ps1 etl
.\scripts\taxi.ps1 start
```

打开 [本地页面](http://127.0.0.1:8501)。如果已经导入并处理过全月数据，只需运行最后一条命令。小样本验证和测试见 [Windows 运行手册](docs/runbook.md)。Linux 和多机部署见 [EC2 部署说明](docs/deployment_ec2.md)及 [AWS Academy 指南](docs/AWS_ACADEMY_EXPERIMENT_GUIDE.md)。

## 实验结果

Spark 清洗了 2,964,624 条输入记录，保留 2,870,059 条行程，并按日期、小时和区域生成 73,902 个聚合组。PostgreSQL 和 PostGIS 提供统计及空间查询，Streamlit 负责交互展示。

| 实验 | 主要结果 |
| --- | --- |
| [Windows 单机](docs/validation.md) | 输入从约 9.8 万条增至 97.8 万条时，清洗与聚合的中位耗时从 3.754 秒增至 4.962 秒。 |
| [EC2 一至两个 worker](docs/AWS_EXPERIMENT_RESULTS.md) | 清洗与聚合从 19.620 秒降到 16.641 秒。同一云端数据库上，全月全区域查询的 p50 从 1,970.211 毫秒降到 74.655 毫秒，这一差异来自使用小时预聚合表。 |
| [输入分片和 JDBC 并发](docs/AWS_SCALING_FOLLOWUP.md) | 三个 worker 处理单月数据时，改用分片并增加 JDBC 写入并发后，完整流程中位耗时从 63.43 秒降到 56.56 秒。 |
| [Spark 参数实验](docs/SPARK_TUNING_RESULTS.md) | 用两个 worker 处理同月数据的四份逻辑副本时，把扫描分区上限改为 16 MiB，清洗与聚合耗时从 15.96 秒降到 11.57 秒。 |

详细配置、计时区间和原始记录见各实验页及 [实验快照](docs/evidence/)。
