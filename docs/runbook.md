# 本地运行手册

所有命令在 `Group Proj` 根目录执行。当前机器已安装好项目独立环境、下载官方输入、初始化数据库并完成全月处理，通常只需要 `start`。

```powershell
.\scripts\taxi.ps1 start
```

打开 [本地应用](http://127.0.0.1:8501)。默认批次为全月；侧栏选日期和小时后点 Apply filters。四个页签分别是地图与趋势、两区域比较、附近区域、实测性能。点击 Refresh published data 清除页面缓存。

## 在新 Windows 机器上复现

前提：已有 Python 3.13 和 Git；不需要系统 Java、PostgreSQL 或 Docker。在根目录依次执行：

```powershell
python scripts/bootstrap_windows.py
.\scripts\taxi.ps1 setup
.\scripts\taxi.ps1 etl -Dataset yellow-2024-01-dev -Fraction 0.033
.\scripts\taxi.ps1 test
.\scripts\taxi.ps1 etl
.\scripts\taxi.ps1 start
```

如果 PowerShell 的脚本策略不允许运行，可用 `powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\taxi.ps1 start`（仅对该子进程生效）。不要把密码写在命令行中；bootstrap 在未存在 `.env` 时生成随机本地密码。

`setup` 会启动数据库，校验/下载三份官方输入，创建 schema，并导入区域边界；可重跑。`etl` 默认处理全月；相同 dataset_id 以事务替换该批次的数据。不同批次各自保留，页面只读取已发布批次。同一批次不能同时运行两个 ETL。失败日志在 `.runtime/logs`，旧的成功版本仍然可读。

## 实验与验证

```powershell
.\scripts\taxi.ps1 test
.\scripts\taxi.ps1 benchmark
# 只补测一个已发布数据集的 SQL：
.\.venv\Scripts\python.exe -m benchmarks.run_queries --dataset yellow-2024-01-full --output results/full-query
.\.venv\Scripts\python.exe -m benchmarks.plot_results results/full-query
```

正式实验会先按固定字段哈希物化三份嵌套样本（约 10 万、50 万、100 万输入），这一步不计入测量。每种规模启动独立 Spark 进程运行 3 次，分别记录启动、清洗/聚合、Parquet、JDBC、校验发布耗时。SQL 使用最大样本，三种时间范围 × 全区域/固定区域；每组预热 3 次，随后随机交替运行明细/聚合各 20 次。记录结果等价性、原始 CSV、p50/p95、查询计划、空间包含关系、环境、输入校验和。

输出为 `results/<UTC时间>/`：`config.json`、`etl_runs.csv`、`query_runs.csv`、`dataset.json`、`spatial_checks.json`、`plans/`、`figures/*.png`、`summary.json`、`summary.md`。实验会覆盖对应样本批次，保留每轮 run 记录和 Parquet。应用可直接展示这些实测图。`--quick` 仅跑每规模一次 ETL，不能作为三次重复的正式结果。

## 停止和状态

```powershell
.\scripts\taxi.ps1 status
.\scripts\taxi.ps1 stop
```

只管理本项目的数据库数据目录和记录了 PID/脚本路径的 Streamlit 进程。退出 Codex 不会自动停止本地服务，机器重启后重新 `start`。默认数据库 `127.0.0.1:55432`，应用 `127.0.0.1:8501`。原生环境和 Docker 环境端口相同，切换前应停止另一种环境。

## 文件位置与 Windows 路径

| 内容 | 项目内路径 |
| --- | --- |
| 原始数据与来源记录 | `data/raw/`、`data/manifest.json` |
| 稳定实验样本与校验和 | `data/sample/` |
| 清洗/聚合 Parquet（按批次/run_id） | `data/processed/` |
| Windows 原生 PostgreSQL 实体文件 | `data/postgres/` |
| Linux 容器 PostgreSQL 实体文件 | `data/postgres-docker/` |
| Spark scratch、warehouse、worker 文件 | `data/spark/` |
| Python 独立环境 | `.venv/` |
| Java、PostgreSQL/PostGIS、JDBC、Hadoop helper | `.runtime/` |
| 下载缓存、Ivy、Matplotlib 缓存 | `.cache/` |
| 本地配置和凭据 | `.env` |
| 实验、日志、截图 | `results/`、`.runtime/logs/`、`artifacts/` |

Windows 原生 PostgreSQL 对中文目录的初始化存在编码问题，Spark 启动脚本也不能正确处理带空格的临时目录。实现自动用空闲盘符（当前为 `Z:`）给 **同一个 Group Proj 目录建立 SUBST 别名**。它不是另一个存储位置，不复制文件，不创建系统服务；`Z:\data\postgres` 和此项目内 `data\postgres` 是同一批文件。重启后自动重建别名；不要在数据库运行中移除该别名。若要手动清除，先 stop，再用 `subst` 核对目标后执行 `subst Z: /D`。

## Git 与团队共享

团队仓库为 [re-mcmohen/COMP4651-NYC-Taxi-Mobility-Explorer](https://github.com/re-mcmohen/COMP4651-NYC-Taxi-Mobility-Explorer)，可见性为 Private，默认分支为 `main`，本地 remote 为 `origin`。组员须先收到并接受协作者邀请；仅转发仓库 URL 不会授予访问权限。组员账号确定后再邀请，当前不猜测或自动添加成员。

`.gitignore` 排除了凭据、大数据、数据库实体文件、依赖、日志、结果和截图。源码、配置样例、文档及一份轻量实验快照可随 Git 共享；完整数据在每台机器的项目目录内下载/生成，不把整个数据库卷提交到 Git。已完成实验的 CSV、环境配置和图表副本位于 [docs/evidence/local-20261114](evidence/local-20261114/README.md)。开发分支与 Pull Request 流程见 [CONTRIBUTING](../CONTRIBUTING.md)。

迁移到 [EC2 与分布式环境](deployment_ec2.md) 时改连接参数和共享数据 URI，使用相同业务代码。不要把当前 Windows 本地模式记录当作 EC2 或多机测试结果。
