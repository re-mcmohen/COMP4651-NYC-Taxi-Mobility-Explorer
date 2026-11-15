# AWS EC2 实验快照：2026-11-15

这份轻量副本来自三台真实 EC2 t2.medium。详细解读见 [AWS 实验结果](../../AWS_EXPERIMENT_RESULTS.md)。

- `cluster_runs.csv`：6 次正式执行 + 2 次成功预热；统计排除预热。
- `cluster_summary.json`：各组 3 次的中位数和 min–max。
- `query_runs.csv`：240 条测量，`correct` 全部为 True。
- `query_summary.json` / `.md`：云端查询结果与环境上下文。
- `trials/<trial_id>/`：正式运行配置、流水线报告和实际 task 主机证据。
- `inventory.json`：实例 ID、角色、私网/实验时公网 IP。
- `figures/`：节点扩展、查询对比、task 主机分布。
- `browser/`：真实页面截图与浏览器验收记录。
- [demo.webm](demo.webm)：实际云端页面操作录像，可供小组下载用于演示。
- `provenance.json`：原始归档及副本文件校验和。

输入 2,964,624 条，有效 2,870,059 条。单/双 worker 清洗聚合中位数为 19.620/16.641 秒；全月查询的明细/预聚合 p50 为 1,970.211/74.655 ms。

完整事件、调试记录和环境文本保留在本机 `results/aws-20261115/`；录像另有一份轻量副本随仓库共享。本快照不包含私钥、密码、数据库实体文件或原始行程文件。此目录禁用 Git 换行转换，保证测量副本的 SHA-256 可跨平台核对。
