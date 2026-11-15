# AWS Academy：从创建 EC2 到取得分布式实验结果

适用项目：NYC Taxi Mobility Explorer。制定日期：2026-11-15。

**目标：用 3 台真实 EC2 跑通 Spark → PostGIS → Streamlit，并比较 1 个 worker 与 2 个 workers 的结果。** 已有 Windows 本地实验继续作为单机基线，云端结果另存，不混写为同一环境。

本手册的三机路径已于 2026-11-15 在三台 Ubuntu 24.04 / t2.medium 上执行，结果见 [AWS 实验结果](AWS_EXPERIMENT_RESULTS.md)。可创建的 Region、实例类型、CPU credit 模式和权限仍以实际 Lab 为准；下文 T3 定价是参考，不是本次 T2 实测账单。50 USD 是账户额度，不代表本次费用。

## 0. 先看整体流程与验收目标

```mermaid
flowchart LR
    PC[本地电脑：SSH 与查看页面] --> Control[EC2 control：master + driver + PostGIS + NFS + app]
    Control --> W1[EC2 worker-1：executor]
    Control --> W2[EC2 worker-2：executor]
    W1 --> NFS[control 上的共享输入与输出]
    W2 --> NFS
    W1 --> DB[control 上的 PostGIS]
    W2 --> DB
```

要得到的证据：

1. master 页面中有两个来自不同私网 IP 的活跃 worker。
2. **同一作业的成功 task 确实出现在两个 worker 主机上**；注册成功本身不等于执行成功。
3. 1/2 workers 都得到相同输入行数、有效行程数，并通过流水线的明细/聚合核对。
4. 两种 worker 数分别至少 3 次正式测量，生成耗时对比图、speedup 和解释。
5. 云端应用可以筛选地图、比较区域、查询附近区域；保存截图与录屏。
6. 全部 CSV、配置、事件日志、图表下载到本地后，再清理 AWS 资源。

本手册采用 control 自建 NFS，不额外申请 EFS、S3 或 EMR 权限。它是真实多主机部署，但 NFS 和数据库都依赖 control，存在单点和性能瓶颈，需在 PPT 限制中说明。

## 1. 创建三台 EC2

### 1.1 在 Learner Lab 中操作

1. 进入课程的 AWS Academy Learner Lab，点击 **Start Lab**，等状态允许后打开 **AWS Console**。
2. 查看 Lab 剩余额度、会话倒计时和本课程支持的服务/实例类型。不要切换到未授权 Region。
3. 打开 EC2 → Instances → Launch instances，创建下表三个实例。
4. 记下它们的 Instance ID、公网 IPv4、私网 IPv4、实例类型、AMI、AZ、EBS 大小与开始时间。

| Name | 实例类型建议 | 系统 | 磁盘 | 角色 |
| --- | --- | --- | --- | --- |
| `taxi-control` | `t3.medium`：2 vCPU / 4 GiB，或 Lab 允许的 `t2.medium` | Ubuntu Server 24.04 LTS，x86_64，纯系统镜像 | 30 GiB gp3 | master、driver、PostGIS、NFS、app |
| `taxi-worker-1` | 与 worker-2 完全相同 | 同上 | 30 GiB gp3 | 2 核 worker，注册 2 GiB 内存 |
| `taxi-worker-2` | 与 worker-1 完全相同 | 同上 | 30 GiB gp3 | 2 核 worker，注册 2 GiB 内存 |

若 Lab 不允许 `t3.medium`，选允许的同级 x86_64 类型，两个 worker 保持一致并如实记录。本次控制台设置已调整为优先使用纯 Ubuntu 24.04 LTS；22.04 不是强制版本，不选择附带 SQL Server 的镜像。若允许非突发型实例且价格合适，可优先用于较稳定测量。不要选 ARM/Graviton 来运行当前硬编码 amd64 Java 路径的镜像。

网络选择：**同一个 VPC、同一个可用区、同一个有 Internet Gateway 路由的公共子网、同一个专用安全组**。启用自动分配公网 IPv4，便于电脑直接 SSH、各主机下载安装依赖；节点互相通信一律使用私网 IP。

使用同一个新建或已有的 SSH key pair，下载 `.pem` 到电脑的安全目录，私钥不上传实例、不放进代码包。IAM role 可保留默认；本流程不要求新建 IAM role，如 Lab 明确要求则选择其已有授权 profile。

### 1.2 安全组只需要两条入站规则

创建 `taxi-cluster-sg`，三台实例都关联它：

| Type | Source | 作用 |
| --- | --- | --- |
| SSH / TCP 22 | My IP，即你电脑当前公网 IP/32 | 电脑 SSH/SCP |
| All traffic | **该安全组自身的 ID**，例如 `sg-...` | Spark 动态端口、JDBC 和 NFS 的节点内部通信 |

出站保留默认允许，用于 apt、镜像和数据下载。安全组自身引用允许组内实例私网互通；不要将 All traffic 的来源填成 `0.0.0.0/0`。应用和 UI 使用 SSH 隧道访问，不增加公网数据库/Spark 端口。

### 1.3 费用与 CPU credits

AWS T3 页面当前展示 `t3.medium` 的参考按需价约 0.0418 USD/小时，三台基本实例费约 0.1254 USD/小时，运行 6 小时约 0.75 USD；**这不是包含所有项目的总价**，具体 Region 和控制台报价优先。[T3 官方规格与价格](https://aws.amazon.com/ec2/instance-types/t3/)

另计 EBS、公网 IPv4、可能的 CPU surplus credits 等。三个公网 IPv4 按官方 0.005 USD/个/小时计约 0.015 USD/小时。[IPv4 官方价格](https://aws.amazon.com/vpc/pricing/)

建议本次以 **5–10 USD 作为含余量的预算目标**，不是强制限额或总费用保证。仅为短时实验运行，不创建 NAT Gateway、负载均衡器或托管数据库。Lab 费用显示可能延迟。

T3 是突发型实例：若获准使用 Unlimited，固定此模式并记录可能的 surplus 费用；若只能 Standard，关注 `CPUCreditBalance`，耗尽后会影响性能比较。不要在一组被限速、另一组未被限速时声称节点扩展效果。[CPU credit 监控](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/burstable-performance-instances-monitoring-cpu-credits.html)

## 2. 本地打包并连接三台主机

下面代码块均标明执行位置。示例 IP/密钥路径都需替换成真实值。

### 2.1 本地 Windows PowerShell

先进入项目目录，将三个公网 IP 填入变量。**这一步不使用 AWS access key/secret key，也不用将 Learner Lab 临时凭据写入代码。**

```powershell
Set-Location -LiteralPath 'E:\D盘备份\HKUST\Y4-Fall term\COMP4651\Group Proj'
$sshKey = 'C:\keys\taxi-lab.pem'
$controlPublic = 'REPLACE_CONTROL_PUBLIC_IP'
$workerOnePublic = 'REPLACE_WORKER_1_PUBLIC_IP'
$workerTwoPublic = 'REPLACE_WORKER_2_PUBLIC_IP'

tar -czf cloud-code.tar.gz --exclude=__pycache__ --exclude=secrets.toml --exclude=credentials.toml app benchmarks config db deploy docs etl scripts taxi tests .streamlit Dockerfile.app Dockerfile.etl requirements-app.txt requirements-etl.txt .dockerignore
if ($LASTEXITCODE -ne 0) { throw '代码打包失败，先检查文件列表。' }
Get-FileHash -Algorithm SHA256 -LiteralPath '.\cloud-code.tar.gz'

scp -i $sshKey cloud-code.tar.gz "ubuntu@${controlPublic}:~/cloud-code.tar.gz"
scp -i $sshKey cloud-code.tar.gz "ubuntu@${workerOnePublic}:~/cloud-code.tar.gz"
scp -i $sshKey cloud-code.tar.gz "ubuntu@${workerTwoPublic}:~/cloud-code.tar.gz"
```

该包明确列出源码和文档，不包含 `.env`、本地数据库、Python 环境或原始大文件。新补充的 `deploy/aws` 和 `benchmarks/run_cluster.py` 会被包含，不依赖你先提交 Git。

打开三个终端分别连接；示例为 control，其余换公网 IP：

```powershell
ssh -i $sshKey "ubuntu@$controlPublic"
```

第一次连接时与 EC2 控制台核对目标再接受 host key。若私钥提示权限过宽，按 Windows OpenSSH 提示将访问范围限制到当前用户；不要改成公开可读。

### 2.2 三台主机分别执行

以下命令是 Ubuntu Bash，不是在本地 PowerShell 中执行。

```bash
mkdir -p ~/taxi
tar -xzf ~/cloud-code.tar.gz -C ~/taxi
cd ~/taxi
sha256sum ~/cloud-code.tar.gz
```

三台包校验和应相同。将实例信息和此校验和记录到本地任务表。

## 3. 三台主机安装 Docker

在每台 Ubuntu 主机执行。使用 Docker 官方 apt 仓库；新建 Ubuntu 实例不需要执行卸载已有 Docker 的步骤。

```bash
sudo apt-get update
sudo apt-get install -y ca-certificates curl python3 nfs-common
sudo install -m 0755 -d /etc/apt/keyrings
sudo curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
sudo chmod a+r /etc/apt/keyrings/docker.asc
. /etc/os-release
printf 'Types: deb\nURIs: https://download.docker.com/linux/ubuntu\nSuites: %s\nComponents: stable\nArchitectures: %s\nSigned-By: /etc/apt/keyrings/docker.asc\n' "$VERSION_CODENAME" "$(dpkg --print-architecture)" | sudo tee /etc/apt/sources.list.d/docker.sources >/dev/null
sudo apt-get update
sudo apt-get install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
sudo systemctl enable --now docker
sudo docker version
sudo docker compose version
```

保存实际 Docker/Compose 版本。若 apt 命令出错，先修复，不继续复制后面的启动命令。[Docker 官方 Ubuntu 安装说明](https://docs.docker.com/engine/install/ubuntu/)

## 4. 每台主机填写自己的配置

三台都在 `~/taxi` 中执行：

```bash
cp deploy/aws/cloud.env.example .env.cloud
chmod 600 .env.cloud
nano .env.cloud
```

将所有 `REPLACE_...` 替换：

- `MASTER_PRIVATE_IP`：control 的私网 IP，三台相同。
- `NODE_PRIVATE_IP`：当前这台实例自己的私网 IP，三台不同。
- `PGHOST`、`SPARK_DRIVER_HOST` 和 `SPARK_MASTER` 中的地址：control 私网 IP。
- control 上的 `PGPASSWORD`：新生成的随机密码。worker 上此密码不用于执行 JDBC，允许填不同的非空值；driver 会在运行任务时通过 JDBC 配置传递所需连接信息。

在 control 上可直接生成随机密码，不将真实密码打印到终端：

```bash
sed -i "s/^PGPASSWORD=.*/PGPASSWORD=$(openssl rand -hex 24)/" .env.cloud
```

各终端都定义一个快捷函数；断开 SSH 重连后需要重新定义：

```bash
cd ~/taxi
dc() {
  sudo docker compose --project-directory "$PWD" --env-file .env.cloud -f deploy/aws/compose.yaml "$@"
}
dc config --quiet
```

`--project-directory "$PWD"` 必须保留，保证源码、数据卷、`.env.cloud` 按项目根目录解析。不要使用根目录原来的单机 Compose 来替代这份多机配置。

## 5. 建立真正共享的输入与输出

### 5.1 只在 control 执行

先把下面三个值替换为真实私网 IP：

```bash
masterPrivate='REPLACE_CONTROL_PRIVATE_IP'
workerOnePrivate='REPLACE_WORKER_1_PRIVATE_IP'
workerTwoPrivate='REPLACE_WORKER_2_PRIVATE_IP'

sudo apt-get install -y nfs-kernel-server
sudo mkdir -p /srv/taxi-shared/raw /srv/taxi-shared/processed /srv/taxi-shared/events /srv/taxi-shared/images
sudo mkdir -p /etc/exports.d
printf '/srv/taxi-shared %s(rw,sync,no_subtree_check,no_root_squash,fsid=0) %s(rw,sync,no_subtree_check,no_root_squash,fsid=0)\n' "$workerOnePrivate" "$workerTwoPrivate" | sudo tee /etc/exports.d/taxi.exports >/dev/null
sudo exportfs -rav
sudo systemctl enable --now nfs-kernel-server
```

`no_root_squash` 用于让实验容器写出共享 Parquet；这里只授权两台 worker 的私网 IP，并由专用安全组隔离。不要向任意地址导出此目录，不把凭据放进共享数据目录。

### 5.2 两台 worker 各自执行

```bash
masterPrivate='REPLACE_CONTROL_PRIVATE_IP'
sudo mkdir -p /srv/taxi-shared
sudo mount -t nfs4 -o vers=4.1,hard,timeo=600,retrans=2,actimeo=0,lookupcache=none "${masterPrivate}:/" /srv/taxi-shared
findmnt -T /srv/taxi-shared
```

确认输出类型为 NFS/NFS4 且来源是 control，不能只是一个没有挂载的本地空目录。实例重启后先重新挂载，再启动 worker。

在 control 写测试文件，两台 worker 都应读到相同内容：

```bash
# control
printf 'taxi shared filesystem check\n' | sudo tee /srv/taxi-shared/shared-check.txt
```

```bash
# 两台 worker
cat /srv/taxi-shared/shared-check.txt
```

主机路径 `/srv/taxi-shared` 在容器内统一映射为 `/project/data/shared`。单独把同名文件复制到各节点本地目录，不能替代共享输出所需的一致文件系统语义。[Ubuntu NFS 文档](https://ubuntu.com/server/docs/network-file-system-nfs/)

## 6. 构建一次镜像、启动服务和导入数据

### 6.1 control 构建并分享相同的 ETL 镜像

```bash
cd ~/taxi
dc build etl app
sudo docker image inspect taxi-etl:cloud --format '{{.Id}}'
sudo docker save taxi-etl:cloud -o /srv/taxi-shared/images/taxi-etl.tar
sudo chmod a+r /srv/taxi-shared/images/taxi-etl.tar
dc up -d db master
dc ps
```

等数据库 healthy 后继续，必要时查看 `dc logs --tail=100 db`。不要同时在 control 启动 worker，保持 control 与两个计算节点分离。

### 6.2 两台 worker 加载镜像并启动

```bash
cd ~/taxi
sudo docker load -i /srv/taxi-shared/images/taxi-etl.tar
sudo docker image inspect taxi-etl:cloud --format '{{.Id}}'
dc up -d worker
dc logs --tail=50 worker
```

三台 `taxi-etl:cloud` 的 image ID 应相同。worker 不需要各自重新构建镜像。

### 6.3 control 下载并导入数据

```bash
dc run --rm etl python -m scripts.download_data
dc run --rm etl python -m scripts.import_zones
sudo cp data/raw/yellow_tripdata_2024-01.parquet /srv/taxi-shared/raw/
sha256sum /srv/taxi-shared/raw/yellow_tripdata_2024-01.parquet
curl -fsS "http://$(grep '^MASTER_PRIVATE_IP=' .env.cloud | cut -d= -f2):8080/json/" -o results-master-state.json
```

原始输入应为 2,964,624 条，SHA-256 应为：

```text
c4d59da7bbc8abaeeeb1727947ee93d9891a71acb42854bd80db1571b2030510
```

在两个 worker 上用 `sha256sum /srv/taxi-shared/raw/yellow_tripdata_2024-01.parquet` 检查相同文件可读。

### 6.4 从电脑打开 master 与应用页面

本地 PowerShell 新开一个窗口，保留此 SSH 连接：

```powershell
$controlPrivate = 'REPLACE_CONTROL_PRIVATE_IP'
ssh -i $sshKey -N -L "8080:${controlPrivate}:8080" -L 8501:127.0.0.1:8501 "ubuntu@$controlPublic"
```

浏览器打开 `http://localhost:8080`，确认两台不同私网 IP 的 worker 为 ALIVE。保存截图。

当前 ETL 配置关闭了作业实时 4040 UI，因此不要把不存在的页面作为步骤前提。正式运行入口会打开 Spark 事件日志并生成每台主机成功执行 task 的证据。[Spark 监控与事件日志](https://spark.apache.org/docs/4.0.1/monitoring.html)

## 7. 先跑通，再做正式实验

### 7.1 小样本连通性验证：control

```bash
dc run --rm etl python -m etl.run_pipeline --dataset cloud-smoke --fraction 0.033
```

必须成功完成：共享输入读取 → Spark 转换 → 共享 Parquet 写出 → JDBC staging → 数据库核对与发布。失败时先看错误，不通过换回 `local[2]` 冒充集群跑通。

小样本用于查网络和权限，不作为扩展性能实验。`--fraction` 会在读取后过滤，因此不能把它当作读取相应比例物理输入的速度。

### 7.2 运行第一份带证据的全月作业：control

两台 worker 均 ALIVE 时：

```bash
dc run --rm etl python -m benchmarks.run_cluster run --workers 2 --repeat 0 --warmup
```

入口会：

- 检查 master 的远程地址、活跃 worker 数和不同主机。
- 固定每个 worker 的 2 核 executor，控制总核数为 4；保留 8 个 shuffle 分区。
- 处理同一份全月原始文件，真实写 Parquet 与数据库。
- 保存 Spark 事件日志，统计成功 task 的 executor 主机。
- 写出 `results/cloud/<trial_id>/` 下的配置、流水线报告、日志和 `worker_evidence.json`。
- 仅当两个预期主机都真正执行成功 task 时，标记 `verified_task_hosts=true`。

全月有效行程应与本地规则相同，为 2,870,059 条；每组计数及距离/车费之和还会在发布前独立核对。看到任务运行在两个主机后，才能写“已验证多机执行”。

如果 `verified_task_hosts` 不成立，检查实际事件里的 Host、executor 注册和日志格式；不要只修改布尔值使其通过。

## 8. 正式实验 A：1 worker 与 2 workers

### 8.1 固定条件

| 条件 | 1 worker | 2 workers |
| --- | --- | --- |
| 输入 | 同一份全月原始文件 | 相同 |
| worker 主机 | 仅 worker-1 | worker-1 + worker-2 |
| 每个 executor | 2 核 / 1 GiB heap | 相同 |
| executor 总核数 | 2 | 4 |
| driver、数据库、NFS | 同一 control | 相同 |
| shuffle / JDBC 分区 | 8 / 2 | 相同 |
| 正式重复 | 3 次 | 3 次 |

这是固定数据量、增加总计算资源的 strong-scaling 测试，不是固定总 CPU 资源的对照。两个 worker 容器不等于两个单机线程。

停止应用 `dc stop app`；采样时不并行跑其他 ETL、SQL 测量、Docker 构建或交互演示。记录 CloudWatch 的 CPUUtilization、CPUCreditBalance 和 credit 模式，保留截图；这些 CPU 指标不能替代内存测量。

### 8.2 如何切换 worker 数

**仅在 worker-2 终端操作：**

```bash
# 1 worker 条件：仅停止 worker-2 容器，不终止或停止 EC2 主机
dc stop worker
```

```bash
# 2 workers 条件：恢复同一 worker-2 容器
dc up -d worker
```

切换后在 master 页面确认 ALIVE 数正好为 1 或 2，等待旧 worker 离线状态更新后再运行。脚本会检查，不以 `SPARK_CORES_MAX=2` 代替停掉第二台 worker。

### 8.3 一次预热与六次正式运行

已经完成两 worker 的第 0 次预热。停掉 worker-2，再预热单 worker：

```bash
# control；确认 master 中恰好一台 ALIVE
dc run --rm etl python -m benchmarks.run_cluster run --workers 1 --repeat 0 --warmup
```

正式运行按 **1、2、2、1、1、2** 的顺序安排，减少所有单节点测量总在前面的顺序偏差。每次只运行一条，等成功结束后再进行下一次。

| 顺序 | worker-2 状态 | control 执行命令 |
| --- | --- | --- |
| 1 | 停止 | `dc run --rm etl python -m benchmarks.run_cluster run --workers 1 --repeat 1` |
| 2 | 启动 | `dc run --rm etl python -m benchmarks.run_cluster run --workers 2 --repeat 1` |
| 3 | 保持启动 | `dc run --rm etl python -m benchmarks.run_cluster run --workers 2 --repeat 2` |
| 4 | 停止 | `dc run --rm etl python -m benchmarks.run_cluster run --workers 1 --repeat 2` |
| 5 | 保持停止 | `dc run --rm etl python -m benchmarks.run_cluster run --workers 1 --repeat 3` |
| 6 | 启动 | `dc run --rm etl python -m benchmarks.run_cluster run --workers 2 --repeat 3` |

在实验时段内保持同一批实例，不中途换机型或重启。OS/NFS/数据库缓存没有被严格清空，结果按自然预热条件解释；NFS 是共享单点，本身可能限制扩展。

若重做整组实验，先把旧 `results/cloud/` 改名保存，再开始新的一组，不把同一条件重复编号的不同批次混入最终图。**不要删掉唯一的旧结果。**

### 8.4 自动汇总结果：control

```bash
dc run --rm etl python -m benchmarks.run_cluster summarize
```

得到：

- `results/cloud/cluster_runs.csv`：原始计时，包含预热标识。
- `results/cloud/summary.json`：两组中位数、min/max、speedup、parallel efficiency。
- `results/cloud/cluster_scaling.png`：清洗聚合与端到端耗时两面板图。
- 每次运行目录内的 `worker_evidence.json`：每台主机实际成功 task 数。
- `/srv/taxi-shared/events/<trial_id>/`：可追溯的 Spark 原始事件。

汇总会排除预热，检查同一输入校验和、相同行数、有效 task 主机证据和每组至少 3 个不同重复编号。只有 CSV 中通过验证的正式运行可以用于主结论。

## 9. 正式实验 B：在 EC2 上补一轮查询性能

分布式计算实验完成后，使用最后一个成功云端数据集，在**同一云端数据库**比较明细与预聚合查询。不要把原 Windows 的 SQL 延迟重新标注为 EC2。

control 执行：

```bash
cloudDataset=$(python3 - <<'PY'
import csv
with open('results/cloud/cluster_runs.csv', newline='') as stream:
    rows = [row for row in csv.DictReader(stream)
            if row['warmup'] == 'False' and row['verified_task_hosts'] == 'True']
print(rows[-1]['dataset_id'])
PY
)
dc run --rm etl python -m benchmarks.run_queries --dataset "$cloudDataset" --output results/cloud-query
dc run --rm etl python -m benchmarks.plot_results results/cloud-query
```

沿用现成程序：三种时间范围 × 全区域/固定区域 × 两种查询实现 × 20 次，合计 240 条计时记录；每组先检查结果，再预热和计时。输出为：

- `results/cloud-query/query_runs.csv`
- `results/cloud-query/summary.md`、`summary.json`
- `results/cloud-query/figures/query_latency.png`
- 查询计划、空间包含关系和数据集记录。

这轮独立 query-only 入口不会自动写完整机器配置；应将 `results/cloud/<trial_id>/config.json`、后面的 `control-environment.txt` 与查询结果一起保存。其 `summary.json` 的 environment 为空，不能据此宣称机器配置已自动完整采集。

## 10. 应用演示与环境证据

完成性能测量后再启动应用：

```bash
dc up -d app
dc ps
```

保留电脑上的 SSH 隧道，在浏览器打开 `http://localhost:8501`。选择正式云端数据集，录制约 60–90 秒：日期/小时筛选 → 区域比较 → 附近区域。地图展示完整区域统计，不称为圆形半径内精确行程数。

在三台主机分别保存环境记录；将 `hostRole` 改成 control、worker-1 或 worker-2：

```bash
cd ~/taxi
hostRole='control'
mkdir -p results
{
  date -u
  uname -a
  lscpu
  free -h
  df -h
  sudo docker version
  sudo docker compose version
  sudo docker image inspect taxi-etl:cloud --format '{{.Id}}'
} > "results/${hostRole}-environment.txt"
```

实验前后可分别记录一次，文件名加 `before`/`after`。不要导出 `.env.cloud` 当作环境证据，其中包含真实数据库密码。另存控制台中三台 EC2 的实例类型、ID、私网 IP、AZ 和 CPU credit 配置，确认是两台独立 worker 实例。

## 11. 如何从结果得出 PPT 结论

### 11.1 分布式部署页

放三机结构图、master 的两 worker 截图，以及某次两 worker 运行的 `worker_evidence.json` 中的主机/task 数。说明“任务在两个独立 EC2 worker 上执行，输出通过核对”。仅有集群配置文件不能支撑该结论。

### 11.2 节点扩展性能页

使用 `cluster_scaling.png`，图下注明：同一完整月份、每 worker 2 核/1 GiB executor、1/2 workers、每组 3 次、相同 NFS 和数据库、误差线为 min–max。

计算：

```text
S = 单 worker 清洗聚合耗时中位数 / 双 worker 清洗聚合耗时中位数
E = S / 2
吞吐量 = 实际输入行数 / 相应清洗聚合耗时
```

不要直接拿原 Windows `local[2]` 和 EC2 双 worker 比较后把差异全部归因于分布式；机器、系统、存储和部署环境都不同。

- 若 S > 1：只说明这份数据、资源和拓扑下的实测提升，并讨论距理想 2 倍的差距。
- 若 S 接近 1：可能是数据量较小、NFS/数据库或固定调度开销占主导，需要结合分阶段耗时讨论。
- 若 S < 1：保留结果，检查 task 分布、credit、分区和 I/O；确认测量正确后可以诚实说明扩展代价。
- 用清洗聚合与端到端两张结果区分计算收益与 JDBC/校验发布瓶颈，不只挑最快的一次。

这些是解释方向，不是提前得到的实验结论。不要在测量前填写加速倍数。

### 11.3 查询优化页

使用云端 `query_latency.png` 和 `summary.md`。说明数据库预热、绕过应用缓存、结果一致性和 p50 延迟。查询优化收益与增加 Spark workers 是不同设计效果，分别解释。

最终至少新增两页证据：**真实多机部署与任务分布**、**1/2 workers 性能对比**；查询图可以替换原单机图或作为环境明确的补充。现有其他数据、系统和正确性页面可以同步制作，不必等待部署结束。

## 12. 保存结果、下载并清理

### 12.1 下载之前先检查

- 6 次正式运行均成功且 task 主机验证通过，CSV 与 summary 均存在。
- 同一源文件校验和和清洗后数量一致。
- cloud-query 结果正确，图表可打开。
- 保存 EC2 截图、master 截图、CPU credit/CPUUtilization 截图、录屏与两台 worker 的环境文本。

control 中打包：

```bash
cd ~/taxi
sudo tar -czf /tmp/taxi-cloud-evidence.tar.gz -C "$PWD" results/cloud results/cloud-query results-master-state.json -C /srv/taxi-shared events
sudo chmod a+r /tmp/taxi-cloud-evidence.tar.gz
```

环境文本和录屏按实际保存位置另外打包/下载；不要把数据库密码或私钥一起打包。

本地 PowerShell：

```powershell
New-Item -ItemType Directory -Force -Path '.\results\aws-downloaded' | Out-Null
scp -i $sshKey "ubuntu@${controlPublic}:/tmp/taxi-cloud-evidence.tar.gz" '.\results\aws-downloaded\'
tar -tzf '.\results\aws-downloaded\taxi-cloud-evidence.tar.gz'
```

解压到新的证据目录，打开 CSV、图表和事件记录核对，再结束远程实验。

### 12.2 资源清理顺序

1. 确认本地已保存全部证据；若以后还要复用数据库，另做逻辑备份，不能只依赖临时云盘。
2. 在 EC2 控制台只选中本项目三台实例，确认 Name/Instance ID，停止或终止。
3. 若结束实验，终止后检查 EBS 卷是否按 Delete on termination 删除；删除不再需要的本项目独立卷与快照。
4. 若分配过 Elastic IP，检查并释放不再使用的地址；本方案默认不创建 Elastic IP。
5. 检查 Region 中没有本项目遗留的收费资源，再结束 Lab 会话。

停止实例仍可能保留收费的 EBS，关闭浏览器不等于停止实例，不能把 End Lab 按钮当作所有资源已永久清理的证明。[AWS 实例生命周期](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/ec2-instance-lifecycle.html)

## 13. 常见阻塞与检查顺序

| 现象 | 先检查 |
| --- | --- |
| SSH timeout | 公网 IP、子网 Internet Gateway 路由、SSH My IP 是否变化、实例状态；不开放所有端口解决 |
| worker 无法注册 | 三台是否同 VPC/安全组；自身引用规则；MASTER_PRIVATE_IP；`dc logs worker` |
| executor 等待/driver unreachable | host 网络；SPARK_DRIVER_HOST 私网地址；driver 39001/39002 可达；不要用 localhost |
| File not found | 两台 worker 是否真的挂载 NFS；容器是否有 `/project/data/shared`；输入 URI 是否一致 |
| NFS 挂载/写出失败 | export 的两台私网 IP、SG 内部规则、`findmnt`、目录权限；不把空目录当挂载成功 |
| 数据库 unhealthy | 配置中的 control 私网 IP与监听地址、PGPASSWORD、55432 端口；查看 db 日志 |
| JDBC timeout | driver 与 executor 到 control 私网 55432 的连通性；不填写容器别名 db 或公网 IP |
| OOM/exit 137 | control 是否启动了不必要的 app；heap 是否为 1g；宿主机内存；不要同时构建与测量 |
| 两 worker 已注册但 task 只在一台 | 检查 cores、executor memory、输入/分区、事件里的 host；核实两台均有可用资源 |
| 双 worker 更慢 | 先保证结果正确、credit 状态和资源一致；分别看计算、NFS、JDBC、发布耗时，不删掉慢结果 |
| 汇总报重复编号/数据不一致 | 是否把不同输入或重做的实验追加到同一 CSV；另存旧组后完整重测 |
| Lab 即将结束 | 先下载现有证据，查看会话续期规则；不假设后台作业一定会继续运行 |

如果部署超过约 2 小时仍未跑通小样本，记录具体错误并优先定位网络/共享路径，不继续堆新服务。今天 slides 截止为 23:59，建议保留至少两小时用于合稿与导出；未完成的云端项目必须如实标注。

## 14. 参考资料

- [EC2 创建与连接官方教程](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/EC2_GetStarted.html)
- [EC2 安全组同组通信规则](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/security-group-rules-reference.html)
- [Spark 4.0.1 Standalone](https://spark.apache.org/docs/4.0.1/spark-standalone.html)
- [Spark 4.0.1 配置](https://spark.apache.org/docs/4.0.1/configuration.html)
- [项目已有部署说明](deployment_ec2.md)
- [本地实测与验证记录](validation.md)
