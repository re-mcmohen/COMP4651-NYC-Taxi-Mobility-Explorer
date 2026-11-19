# Spark 参数实验原始证据

实验日期为 2026-11-19，使用同一组四台 EC2。说明、结果及复测入口见[报告](../../SPARK_TUNING_RESULTS.md)。

- [Spark 阶段正式测量](screen.csv)包含 210 次筛选、实际任务数和各阶段计时。[筛选中位数](screen-medians.csv)
- [端到端正式测量](pipeline.csv)包含 18 次完整流水线启动至发布、Spark 任务数和阶段拆解。[候选选择记录](selection.json)
- [预跑](pilot.csv)保留四次试测。[汇总 JSON](summary.json)按配置保存中位数及范围。
- [生效的 Spark 参数](verified-configs.json)从 JVM 环境和 Spark SQL 执行事件核对。[完整原始事件、生产流水线报告与日志](spark-tuning-full.tar.gz)
- [主机配置](environment.json)与 `vmstat-*.txt` 保留运行环境和系统采样。[文件校验](provenance.json)
- [Spark 配置热图](spark-parameters.png)与[端到端对照图](spark-pipeline.png)可用于课程报告。
