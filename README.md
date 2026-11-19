# NYC Taxi Mobility Explorer

纽约出租车出行探索平台 | COMP4651 Group Project | Wide Project / W2

> 当前状态：本地与三台真实 EC2 的 Spark → PostGIS → Streamlit 均已验证。全月输入 2,964,624 条，有效 2,870,059 条、小时/区域聚合 73,902 条；完成单/双 worker 各三次正式测量及 240 条云端查询测量。结果和 PPT 素材见 [AWS 实验结果](docs/AWS_EXPERIMENT_RESULTS.md)。
>
> **从这里运行：[本地运行手册](docs/runbook.md)**。当前电脑执行 `.\scripts\taxi.ps1 start`，然后打开 [应用](http://127.0.0.1:8501)。所有数据、数据库、独立依赖环境和运行产物均保存在本项目内。团队使用[私有 GitHub 仓库](https://github.com/re-mcmohen/COMP4651-NYC-Taxi-Mobility-Explorer)，默认分支为 main；[协作流程](CONTRIBUTING.md)。技术说明见 [实现设计](docs/architecture.md)、[数据字典](docs/data_dictionary.md)、[EC2 部署准备](docs/deployment_ec2.md)、[组件来源](THIRD_PARTY.md)。
>
> 文档日期：2026-11-14。课程要求依据项目内的 [Project Guidelines](docs/reference/Project_Guidelines_2026-1.pdf) 第 1、3、4 页整理；slides 日期按用户最新说明更新。项目设计和内部验收目标是本组拟定方案，不是额外的课程规定。
>
> **当前执行安排见 [TEAM_EXECUTION_PLAN.md](TEAM_EXECUTION_PLAN.md)：slides 于 2026-11-15 23:59 前提交，一人统一实现，其他成员负责数据、实验和 PPT；四人均等发言。**

## 1. 项目目标

构建一个可以交互筛选时间、比较区域、查询附近区域的纽约出租车出行分析平台。

核心问题：**不同时间、不同区域的已完成出租车行程有什么差异？**

用户通过地图和图表探索上车次数、行程距离和车费，系统通过 Spark 完成批量处理，通过 PostGIS 执行地理查询，通过 Streamlit 提供交互界面。

选择这个范围的原因：公开数据便于获取；地图和筛选适合现场演示；离线处理与在线查询分离；可以围绕数据规模、查询范围和预聚合策略开展性能实验。

分析边界：已完成行程只能作为需求的代理指标，不能直接代表未满足需求、实时客流或司机利润。项目提供描述性分析，不承诺调度优化或因果结论。

## 2. 课程要求

### 2.1 必须满足的要求

| 要求 | 课程依据 | 本项目如何落实 |
| --- | --- | --- |
| 每组恰好 4 位学生 | 第 1 页 | 四人分工，所有成员参与汇报 |
| 选题属于云计算或大数据领域 | 第 1 页 | 使用 Spark 的数据处理与数据库分析应用 |
| Wide 路线整合至少三种有实际作用的技术 | 第 1、3、4 页 | Spark、PostGIS、Streamlit 形成完整数据链路 |
| 实现可工作的应用或服务 | 第 3、4 页 | 公开原始数据到交互页面的端到端流程 |
| 使用公开数据评价结果 | 第 3、4 页 | NYC TLC 行程数据和 Taxi Zone 数据 |
| 在多个工作负载或场景下分析性能 | 第 4 页 | 多种数据规模、查询范围、原始明细与预聚合查询 |
| 代码包含有实质性的开发或定制 | 第 4 页 | 自行实现清洗、聚合、空间查询、联动页面与实验工具 |
| 说明复用组件和本组贡献 | 第 4 页 | 报告中分别说明框架、数据来源和自编模块 |
| 在实际云或大数据平台运行，并说明复现环境 | 第 4 页 | 首先使用开源 Spark 框架；记录容器、资源和运行模式 |
| 用代码与实验支撑结论，讨论设计选择和限制 | 第 4 页 | 保留实验配置、原始记录、正确性检查和结果图 |

技术栈示例不是强制组合；本项目主动采用与 W2 示例一致的三个核心组件。Docker 用于复现环境，不依靠将它额外计数来满足三技术要求。指南允许开源框架作为平台示例，未规定必须使用付费云；若课程另有补充通知，以最新通知为准。

### 2.2 提交物与评分

项目共占课程总成绩的 20%。下表权重均指课程总成绩。

| 提交物 | 权重 | 要求 |
| --- | --- | --- |
| Project report | 10% | Canvas 提交 PDF；单栏；字体至少 10 pt；不超过 5,000 words，参考文献不计入 |
| Source code | 5% | Canvas 提交可运行源码 ZIP；说明环境与执行方法 |
| Presentation | 5% | 10–15 分钟；四位成员都发言，时间均等；提交 slides |

报告应覆盖动机、设计、实现、实验与结论。往年报告仅可参考格式，不复用其内容、方法或结果。指南建议在 GitHub 托管并在报告中链接，但不能替代 Canvas 的 ZIP 提交。

### 2.3 当前截止时间

| 事项 | 日期与时间 | 依据 |
| --- | --- | --- |
| Group formation | 2026-10-06 09:00 | 原指南 |
| Presentation slides | **2026-11-15 23:59** | **用户最新明确提供，覆盖原指南中的 11 月 8 日** |
| Report & source code | 2026-12-01 23:59 | 原指南，尚无进一步更新 |

指南说明：slides、report 和 source code 最多接受迟交 3 天，每天扣该项总分的 10%。指南页面没有标明时区，应核对 Canvas 的课程设置。

**Slides 排期按最新的 11 月 15 日 23:59 执行，内部目标为当天 21:00 提交。** 分工计划按北京时间/香港时间（UTC+8）安排；实际 presentation 日期尚未提供。先完成可讲解的精简系统和初步实验，再继续完善 12 月 1 日的报告与源码；具体分工与逐时节点见最新执行计划。

## 3. 功能范围

### 3.1 必做版本（MVP）

| 功能 | 交互与输出 | 验收方式 |
| --- | --- | --- |
| 区域出行地图 | 按日期、小时范围筛选，以区域色块展示上车次数，悬浮显示区域名和指标 | 筛选后地图与汇总指标一致 |
| 时间趋势 | 每小时趋势；工作日与周末对比 | 对比使用每个自然日平均值，避免天数不同造成误导 |
| 两区域比较 | 选择两个区域，比较行程数、平均距离、平均车费 | 与相同筛选条件下的数据库结果一致 |
| 附近区域查询 | 使用预设地点或经纬度输入，选择半径，展示满足空间条件的区域及其统计 | PostGIS 实际执行空间查询，结果区域在地图中高亮 |
| 性能分析 | 展示实测的批处理与查询性能图，以及测试环境 | 能追溯到配置、原始测量记录和代码 |

附近查询定义为“查找距离指定点不超过 R 米的出租车区域，展示这些完整区域的统计”。数据只有区域 ID，**不能宣称得到半径内精确上车点或精确行程数**。MVP 不依赖地图点击插件，地点预设和输入框即可完成操作。

### 3.2 完成必做版本后再考虑

- 扩展到第二个月，分析跨月差异。
- 在性能实验中加入小规模并发查询。
- 增加出发区域到目的地区域的热门路线；需要额外的 OD 聚合表。
- 将已验证的同一套环境迁移到云主机，记录成本与资源限制。

首版不安排实时流处理、预测模型、LLM、登录系统、独立前后端或 Kubernetes。

## 4. 系统架构

```mermaid
flowchart LR
    Trips[公开行程 Parquet] --> Spark[Spark 清洗与小时聚合]
    Zones[区域边界与名称表] --> Import[边界检查与坐标转换]
    Spark --> Clean[清洗后 Parquet]
    Spark --> DB[(PostgreSQL + PostGIS)]
    Import --> DB
    DB --> Query[参数化统计与空间查询]
    Query --> UI[Streamlit 地图与图表]
    Clean --> Bench[性能与正确性实验]
    DB --> Bench
    Bench --> Results[CSV 原始记录与实验图]
```

| 技术 | 实际职责 | 需要展示的证据 |
| --- | --- | --- |
| Spark / PySpark | Parquet 读取、字段校验、清洗、按日期/小时/上车区域聚合，写入数据库 | 作业代码、处理行数、耗时及输出 |
| PostgreSQL + PostGIS | 明细与聚合存储、参数化 SQL、区域地理查询 | 数据表、查询代码、空间查询结果与执行计划 |
| Streamlit | 筛选、区域地图、趋势与比较页面 | 可操作的完整应用 |
| Docker Compose（辅助） | 统一数据库、应用、批处理运行环境 | 固定版本配置与复现说明 |

推荐通过 JDBC 将 Spark 结果写入 PostgreSQL，并明确配置 PostgreSQL 驱动。地图采用 PyDeck 的 GeoJSON 图层，统计图采用 Plotly；二者是界面依赖，不作为独立服务。

先用单机 Spark 本地模式跑通，记录实际核数与内存。只有真的完成多 worker/多节点部署和测试后，才描述为相应的分布式运行；不把本地模式实验称为集群扩展实验。

批处理在演示前完成，页面交互查询数据库，不在每次修改筛选条件时重新启动 Spark。

## 5. 数据与统计口径

### 5.1 数据选择

- 官方入口：[NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)。
- 首版固定使用 **2024 年 1 月 Yellow Taxi**，先用可复现小样本开发，再处理完整月份。
- 同时获取官方 Taxi Zone Lookup Table 和区域边界文件；下载时核对实际格式、坐标系和文件内容。
- 记录下载 URL、时间、文件大小、SHA-256、schema、原始与清洗后的行数。实际数据量和耗时以运行结果为准。
- 原始大文件、数据库卷和本地凭据不纳入源码 ZIP；提交下载方法及轻量验证样本，核对其来源与使用条件。

### 5.2 最少保留的行程字段

| 原始字段 | 用途 |
| --- | --- |
| `tpep_pickup_datetime` | 日期、小时、星期、上车时间筛选 |
| `tpep_dropoff_datetime` | 计算时长并检查异常 |
| `PULocationID` | 上车区域关联和地图统计 |
| `DOLocationID` | 保留供可选 OD 分析使用 |
| `trip_distance` | 行程距离，单位 mile |
| `fare_amount` | 基础车费，单位 USD；不等于含税费/小费的总支付额 |

清洗策略需配置化并输出逐项统计：时间字段合法、下车晚于上车、上车时间位于目标月、距离为有限正数、基础车费为有限非负数。若增加时长或距离上限，要说明依据和过滤比例。缺失字段或 schema 变化应明确报错。

时间按纽约当地日历口径处理；不能把无时区的本地时间直接解释为 UTC。若扩展到夏令时切换月份，需补充时间歧义处理方案。

区域 ID 未匹配到有效边界时保留为 unknown/unmapped 统计，不因地图关联静默丢弃。相同字段的行程不一定是重复记录，不默认去重。

### 5.3 拟定数据库结构

| 表 | 粒度/关键字段 | 作用 |
| --- | --- | --- |
| `taxi_zones` | `location_id` 主键；区域名、borough、`geom`、`geog` | 区域边界与空间查询；统一到 EPSG:4326 |
| `trip_core` | 每条清洗后行程；批次 ID、上车/下车时间、区域 ID、距离、车费 | 正确性核对与明细查询性能基线 |
| `zone_hourly_stats` | 主键：`dataset_id, pickup_date, pickup_hour, pickup_zone_id` | 页面查询用预聚合结果 |
| `pipeline_runs` | 每次作业的批次 ID、输入校验和、配置、行数、耗时、状态 | 追踪数据版本与复现 |

`dataset_id` 区分固定样本与完整月份。聚合表至少存储 `trip_count`、`distance_sum`、`fare_sum`；页面平均值通过 `SUM(sum) / SUM(trip_count)` 计算，避免对各组平均值再取平均。核心数值为空的行已由清洗策略排除，分母应与该策略一致。

日期范围使用左闭右开边界；小时按 0–23 的整点桶筛选。工作日/周末对比使用选定日历范围内各类天数作为分母，包括没有行程的日期；空结果显示无数据，平均值不以 0 代替。

基础索引覆盖明细与聚合的常用日期/区域筛选；`taxi_zones.geog` 建 GiST 索引。半径查询使用 `ST_DWithin(geog, point_geography, radius_m)`，单位是米，不能直接将经纬度 geometry 的角度当米使用。区域表很小，空间索引是否加速必须实测，不预设提升。

重复执行同一批次应替换该批次数据或安全跳过，不能追加出双份统计；使用 staging 和事务发布，避免页面读取半成品。

## 6. 实现目录结构

实际实现目录如下；当前页面集中在 `app/Home.py`，查询在 `taxi/queries.py`，配置使用 JSON。

```text
Group Proj/
├── README.md                     # 项目说明、课程要求、架构与范围
├── IMPLEMENTATION_PLAN.md        # 阶段任务、四人分工、实验和汇报安排
├── TEAM_EXECUTION_PLAN.md        # 最新分工、11/15 截止前节点、逐页 PPT 和实验职责
├── compose.yaml                 # 数据库、应用、ETL、可选 Spark master/workers
├── compose.cluster.yaml         # Standalone 集群 driver 配置
├── Dockerfile.app               # Streamlit 容器（部署待验证）
├── Dockerfile.etl               # Spark、Java 与 JDBC 容器（部署待验证）
├── requirements-app.txt         # 固定应用依赖
├── requirements-etl.txt         # 固定数据处理依赖
├── requirements-lock.txt        # 本地完整解析版本
├── .env.example                 # 无真实凭据的配置样例
├── .gitignore                   # 排除大数据、数据库卷与凭据
├── config/
│   ├── project.json             # 月份、字段与抽样口径
│   └── benchmark.json           # 数据规模、查询与重复次数
├── scripts/
│   ├── download_data.py          # 下载、校验及生成 manifest
│   ├── import_zones.py           # 边界导入、坐标转换与完整性检查
│   ├── prepare_samples.py        # 稳定嵌套实验样本
│   ├── bootstrap_windows.py      # 项目独立原生环境
│   └── taxi.ps1                  # 启动/停止/ETL/测试/实验入口
├── etl/
│   ├── clean_trips.py            # PySpark 清洗
│   ├── aggregate_trips.py        # 小时/区域聚合
│   └── run_pipeline.py           # 串联任务与批次发布
├── db/
│   ├── init/                    # schema、扩展和索引 SQL
├── taxi/                        # 配置、连接、查询与 Windows 路径兼容
├── app/
│   └── Home.py                  # 四个功能页签和性能结果
├── benchmarks/
│   ├── run_all.py               # 批处理耗时与吞吐测量
│   ├── run_queries.py           # 查询耗时及正确性核对
│   └── plot_results.py          # 从原始记录生成结果图
├── tests/                       # 清洗边界、聚合正确性、空间语义与重跑检查
├── data/                        # raw、processed、sample、manifest；不提交大文件
├── results/                     # 具备批次标识的实验 CSV、配置与图表
├── docs/                        # 运行手册、数据字典、实现与部署说明
├── .runtime/                    # 项目内 Java、PostgreSQL/PostGIS、JDBC、日志
├── .venv/                       # 独立 Python 依赖
└── .cache/                      # 下载、Ivy、Matplotlib、PROJ 缓存
```

## 7. 运行与验证方式

Windows 本地环境的安装、下载、初始化、全月处理、应用与测试命令已实际执行，完整步骤见 [运行手册](docs/runbook.md)。以下为同一流程的概览；Docker/EC2 命令另见 [部署说明](docs/deployment_ec2.md)，尚待目标环境验证。

操作顺序：

1. Windows 执行 bootstrap 准备项目内环境；Linux/EC2 按部署说明构建容器。
2. 按 `.env.example` 创建本地配置，启动 PostGIS 并等待健康检查通过。
3. 下载并校验行程、区域名表和边界文件，建立数据 manifest。
4. 初始化 schema，导入区域，运行小样本 ETL，核对统计。
5. 运行完整月份 ETL，发布明细和预聚合表。
6. 启动 Streamlit，验证各页面与筛选条件。
7. 运行固定实验配置，生成原始 CSV 和结果图。
8. 在干净环境按 README 再执行一次，确认他人可复现。

建议先以单机、2 个 Spark 工作线程、单用户页面作为基准配置；资源配置在 P0 验证后固定。若机器资源不足，缩小数据规模并明确报告，不把目标配置写成已验证环境。

## 8. 完成标准

以下是本组拟定的验收标准，并非课程额外规定。

- [x] Spark → PostGIS → Streamlit 的端到端链路真实运行。
- [x] 地图、趋势、区域比较、附近区域查询均能操作。
- [x] 至少三种数据规模、三种时间查询范围有可复现性能记录。
- [x] 原始明细与预聚合查询结果一致；统计能追溯到清洗后记录。
- [x] 地图区域合计 + unknown/unmapped 行程数 = 相同筛选条件下的全体行程数。
- [x] 同一批次重复运行不重复计数，应用只读取成功发布的批次。
- [ ] 主演示环境中常用筛选交互以 2 秒内完成为优化目标，报告实测值与缓存状态；未达标时记录原因。
- [ ] 公共数据、依赖、硬件/容器资源、限制和本组贡献都有说明。
- [ ] 四位成员完成 10–15 分钟等时汇报，备好截图和录屏。
- [ ] 报告 PDF、源码 ZIP 和 slides 满足课程要求，并核对最新截止日期。

## 9. 实现计划与参考

**AWS Academy 多机实操：见 [EC2 分布式实验完整流程](docs/AWS_ACADEMY_EXPERIMENT_GUIDE.md)**。三台真实 EC2 的部署、1/2 workers 对比和云端 SQL 测量已完成；图表、CSV、截图与讲解建议见 [AWS 实验结果](docs/AWS_EXPERIMENT_RESULTS.md)。

四台 EC2 的 1/2/3 worker 续测覆盖输入分片、JDBC 写入并发以及四倍重放。[Spark 扩展实验报告](docs/AWS_SCALING_FOLLOWUP.md)

Spark 参数续测覆盖扫描分区、shuffle、AQE 和 executor 布局，包含 210 次 Spark 阶段测量和 18 次全链路复测。[Spark 参数与并行度结果](docs/SPARK_TUNING_RESULTS.md)

**最新任务归属、slides 前排期、逐页 PPT 和实验交接见 [TEAM_EXECUTION_PLAN.md](TEAM_EXECUTION_PLAN.md)。** 完整项目的技术工作包与实验细节见 [IMPLEMENTATION_PLAN.md](IMPLEMENTATION_PLAN.md)；涉及角色、优先级和日期时，以最新执行计划为准。

- [课程项目指南](docs/reference/Project_Guidelines_2026-1.pdf)：课程要求的来源。
- [NYC TLC 数据入口](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)：行程、区域表、边界和数据字典。
- [Spark JDBC 数据源](https://spark.apache.org/docs/latest/sql-data-sources-jdbc.html)：批处理与 PostgreSQL 对接。
- [PostGIS ST_DWithin](https://postgis.net/docs/ST_DWithin.html)：空间范围查询及距离单位。
- [Streamlit 图表组件](https://docs.streamlit.io/develop/api-reference/charts)：交互展示。
- [Streamlit 缓存说明](https://docs.streamlit.io/develop/concepts/architecture/caching)：页面优化；实验需与应用缓存分开测量。

技术文档的 `latest` 链接只用于查阅。P0 阶段选定兼容版本后，应记录精确版本、镜像标签/摘要和对应版本的文档链接。
