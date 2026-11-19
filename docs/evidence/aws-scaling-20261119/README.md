# EC2 扩展实验原始记录

本目录保存 2026-11-19 四台 EC2 的 Spark 扩展实验记录。实验条件、结果解读和复测方法见[报告](../../AWS_SCALING_FOLLOWUP.md)。

- [逐次计时](runs.csv)记录 36 次正式测量及 1 次预热。
- [分组统计](summary.json)保存各项中位数、最小值与最大值。[结果图](scaling.png)
- [输入清单](inputs.json)记录原文件和分片的大小、行数与 SHA-256。[输入准备计时](preparation_repeats.json)
- [PostgreSQL 交叉核对](published_checks.json)保存 24 个全月批次相对当日双 worker 原始格式基线的分组比对。
- `trials/` 保存每次配置、数据质量与分阶段耗时，以及实际 Spark 执行主机和扫描任务记录。
- [主机配置](environment.json)和 `vmstat-*.txt` 记录实验环境与系统采样。[校验清单](provenance.json)

[完整 Spark 事件及作业日志](scaling-full.tar.gz)的 SHA-256 已与 control 生成的值比对。
