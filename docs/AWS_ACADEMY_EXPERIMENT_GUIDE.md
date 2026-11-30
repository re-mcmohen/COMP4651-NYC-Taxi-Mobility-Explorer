# Three-host Spark on AWS Academy

This setup runs the NYC Taxi pipeline on one control host and two Spark workers. We used it on three Ubuntu 24.04 EC2 instances on 2026-11-15. See the [measured results](AWS_EXPERIMENT_RESULTS.md) for the exact setup and timing results.

```mermaid
flowchart TB
    Control["Control · Spark master and driver"]
    Control --> W1["Worker 1"]
    Control --> W2["Worker 2"]
    W1 --> NFS["Control · shared NFS"]
    W2 --> NFS
    W1 --> DB["Control · PostgreSQL/PostGIS"]
    W2 --> DB
    DB --> App["Control · Streamlit"]
```

## Launch the instances

Start the AWS Academy Learner Lab and open the AWS console. Check the permitted region, instance types, remaining time, and budget. Create these EC2 instances:

| Name | Image and storage | Role |
| --- | --- | --- |
| `taxi-control` | Ubuntu Server 24.04 LTS x86-64, 30 GiB gp3 | Spark master and driver, PostGIS, NFS, Streamlit |
| `taxi-worker-1` | Same image and storage | Spark worker, 2 cores and 2 GiB advertised memory |
| `taxi-worker-2` | Same image and storage | Spark worker, 2 cores and 2 GiB advertised memory |

Use the same instance type for both workers. The measured setup used `t2.medium` (2 vCPU, 4 GiB RAM) for all three hosts. If the lab offers `t3.medium`, it has the same nominal CPU and memory. The Java path in the image targets x86-64. Check the console's rates for the instances, EBS, public IPv4, and any surplus CPU credits. Record the burst-credit mode and `CPUCreditBalance` when available. [EC2 T3 pricing](https://aws.amazon.com/ec2/instance-types/t3/) · [CPU credit metrics](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/burstable-performance-instances-monitoring-cpu-credits.html)

Use one VPC, one availability zone, and one public subnet with an internet gateway route. Enable public IPv4 for SSH and use private IPs for communication between hosts. Attach one dedicated security group to all three instances:

| Inbound rule | Source | Purpose |
| --- | --- | --- |
| SSH (TCP 22) | Your public IP address, as a /32 | SSH and SCP from your computer |
| All traffic | The dedicated security group's own ID | Private Spark, PostGIS, and NFS traffic between the three hosts |

Keep the private SSH key on your computer. Use SSH forwarding for the Spark and Streamlit interfaces. Record the instance IDs, public and private addresses, instance type, AMI, availability zone, disk size, and start time.

## Copy the code

In local PowerShell, set the checkout path, private key path, and public IPs. This archive contains the application, configuration examples, benchmark runners, and documentation. Keep local credentials, runtime directories, and data outside the archive.

```powershell
Set-Location -LiteralPath 'C:\path\to\COMP4651-NYC-Taxi-Mobility-Explorer'
$sshKey = 'C:\keys\taxi-lab.pem'
$controlPublic = 'REPLACE_CONTROL_PUBLIC_IP'
$workerOnePublic = 'REPLACE_WORKER_1_PUBLIC_IP'
$workerTwoPublic = 'REPLACE_WORKER_2_PUBLIC_IP'

tar -czf cloud-code.tar.gz --exclude=__pycache__ --exclude=secrets.toml --exclude=credentials.toml app benchmarks config db deploy docs etl scripts taxi tests .streamlit Dockerfile.app Dockerfile.etl requirements-app.txt requirements-etl.txt .dockerignore
if ($LASTEXITCODE -ne 0) { throw 'Could not package the source. Check the file list.' }
Get-FileHash -Algorithm SHA256 -LiteralPath '.\cloud-code.tar.gz'

scp -i $sshKey cloud-code.tar.gz "ubuntu@${controlPublic}:~/cloud-code.tar.gz"
scp -i $sshKey cloud-code.tar.gz "ubuntu@${workerOnePublic}:~/cloud-code.tar.gz"
scp -i $sshKey cloud-code.tar.gz "ubuntu@${workerTwoPublic}:~/cloud-code.tar.gz"
```

Open an SSH session for each host, substituting its public IP. Verify the SSH host key when connecting for the first time.

```powershell
ssh -i $sshKey "ubuntu@$controlPublic"
```

On each Ubuntu host, unpack the archive. Compare its SHA-256 with the local value.

```bash
mkdir -p ~/taxi
tar -xzf ~/cloud-code.tar.gz -C ~/taxi
cd ~/taxi
sha256sum ~/cloud-code.tar.gz
```

## Install Docker and configure each host

On all three hosts, install Docker from its Ubuntu package repository. Save the installed Docker and Compose versions. [Docker installation instructions](https://docs.docker.com/engine/install/ubuntu/)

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

In `~/taxi` on each host, copy and edit the cloud environment example:

```bash
cp deploy/aws/cloud.env.example .env.cloud
chmod 600 .env.cloud
nano .env.cloud
```

- Set `MASTER_PRIVATE_IP` to the control host's private IP on all three hosts.
- Set `NODE_PRIVATE_IP` to the local instance's private IP.
- Use the control host's private IP for `PGHOST`, `SPARK_DRIVER_HOST`, and the address in `SPARK_MASTER`.
- Set a random `PGPASSWORD` on control. Worker configs can use a different nonempty placeholder because the driver supplies JDBC connection information.

To generate the password on control without printing it:

```bash
sed -i "s/^PGPASSWORD=.*/PGPASSWORD=$(openssl rand -hex 24)/" .env.cloud
```

Define the following helper in each SSH shell, including after reconnecting. `--project-directory` anchors volume paths and build contexts to the checkout.

```bash
cd ~/taxi
dc() {
  sudo docker compose --project-directory "$PWD" --env-file .env.cloud -f deploy/aws/compose.yaml "$@"
}
dc config --quiet
```

## Mount shared storage

On control, replace the private IP placeholders and set up the NFS share. This three-host configuration uses `no_root_squash` so the experiment containers can write Parquet. The export is limited to the two private worker addresses. Keep credentials outside the share.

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

On both workers, mount the same share and check the mount source and filesystem type. After a reboot, remount it before starting the worker.

```bash
masterPrivate='REPLACE_CONTROL_PRIVATE_IP'
sudo mkdir -p /srv/taxi-shared
sudo mount -t nfs4 -o vers=4.1,hard,timeo=600,retrans=2,actimeo=0,lookupcache=none "${masterPrivate}:/" /srv/taxi-shared
findmnt -T /srv/taxi-shared
```

Write a file on control, then read it from both workers:

```bash
# control
printf 'taxi shared filesystem check\n' | sudo tee /srv/taxi-shared/shared-check.txt
```

```bash
# Run on both workers.
cat /srv/taxi-shared/shared-check.txt
```

The host directory `/srv/taxi-shared` is mounted at `/project/data/shared` inside all containers. Spark needs the same files and output directory on all hosts. [Ubuntu NFS guide](https://ubuntu.com/server/docs/network-file-system-nfs/)

## Build, start, and import

On control, build the ETL and app images and export the ETL image to the share. Start PostgreSQL and the Spark master and wait for the database to become healthy. Check `dc logs --tail=100 db` if it does not.

```bash
cd ~/taxi
dc build etl app
sudo docker image inspect taxi-etl:cloud --format '{{.Id}}'
sudo docker save taxi-etl:cloud -o /srv/taxi-shared/images/taxi-etl.tar
sudo chmod a+r /srv/taxi-shared/images/taxi-etl.tar
dc up -d db master
dc ps
```

On both workers, load the ETL image and start the worker. Confirm its image ID matches control.

```bash
cd ~/taxi
sudo docker load -i /srv/taxi-shared/images/taxi-etl.tar
sudo docker image inspect taxi-etl:cloud --format '{{.Id}}'
dc up -d worker
dc logs --tail=50 worker
```

On control, download the TLC files, import zones, and copy the trip Parquet into NFS:

```bash
dc run --rm etl python -m scripts.download_data
dc run --rm etl python -m scripts.import_zones
sudo cp data/raw/yellow_tripdata_2024-01.parquet /srv/taxi-shared/raw/
sha256sum /srv/taxi-shared/raw/yellow_tripdata_2024-01.parquet
curl -fsS "http://$(grep '^MASTER_PRIVATE_IP=' .env.cloud | cut -d= -f2):8080/json/" -o results-master-state.json
```

The original file has 2,964,624 rows and this SHA-256:

```text
c4d59da7bbc8abaeeeb1727947ee93d9891a71acb42854bd80db1571b2030510
```

Check the file with `sha256sum /srv/taxi-shared/raw/yellow_tripdata_2024-01.parquet` on both workers.

From local PowerShell, forward the Spark master UI and Streamlit ports. Keep this connection open.

```powershell
$controlPrivate = 'REPLACE_CONTROL_PRIVATE_IP'
ssh -i $sshKey -N -L "8080:${controlPrivate}:8080" -L 8501:127.0.0.1:8501 "ubuntu@$controlPublic"
```

Open [the Spark master UI](http://localhost:8080) and check for two live workers with different private IPs. The trial runner enables Spark event logging and reports where tasks execute. This setup disables the live driver UI on port 4040. [Spark event logging](https://spark.apache.org/docs/4.0.1/monitoring.html)

## Run the cluster benchmark

First run a small batch on control to check the shared input, Spark transformation, shared Parquet writes, JDBC staging, and database publication.

```bash
dc run --rm etl python -m etl.run_pipeline --dataset cloud-smoke --fraction 0.033
```

The `--fraction` filter runs after reading the input. This smoke test checks connectivity and permissions.

For the benchmark, keep the same full-month input, control host, NFS share, and database. Each executor gets two cores and a 1 GiB heap. Use eight shuffle partitions and two JDBC write partitions throughout. One worker provides two executor cores and two workers provide four. Run only one trial at a time and stop the app with `dc stop app` while measuring. If accessible, save CPU utilization and credit metrics.

With both workers live, warm up on control:

```bash
dc run --rm etl python -m benchmarks.run_cluster run --workers 2 --repeat 0 --warmup
```

To switch to one worker, run the first command **on worker-2**. To return to two, run the second on the same host. After either change, wait for the master UI to show the expected worker count.

```bash
# Stop the worker-2 container and leave the instance running.
dc stop worker
```

```bash
# Start the worker-2 container again.
dc up -d worker
```

Warm up the one-worker setup from control:

```bash
# On control, after the master lists one live worker.
dc run --rm etl python -m benchmarks.run_cluster run --workers 1 --repeat 0 --warmup
```

Run these six trials in order from control, changing worker-2's state as indicated:

| Order | Worker-2 | Command |
| ---: | --- | --- |
| 1 | Stopped | `dc run --rm etl python -m benchmarks.run_cluster run --workers 1 --repeat 1` |
| 2 | Running | `dc run --rm etl python -m benchmarks.run_cluster run --workers 2 --repeat 1` |
| 3 | Running | `dc run --rm etl python -m benchmarks.run_cluster run --workers 2 --repeat 2` |
| 4 | Stopped | `dc run --rm etl python -m benchmarks.run_cluster run --workers 1 --repeat 2` |
| 5 | Stopped | `dc run --rm etl python -m benchmarks.run_cluster run --workers 1 --repeat 3` |
| 6 | Running | `dc run --rm etl python -m benchmarks.run_cluster run --workers 2 --repeat 3` |

Check for 2,870,059 valid trips and successful grouped-count, distance, and fare checks. For the two-worker trials, check that `worker_evidence.json` reports successful tasks from both hosts and that `verified_task_hosts` is true. If rerunning the whole suite, archive the old `results/cloud/` first so different sets of trials stay separate.

On control, summarize the validated formal trials:

```bash
dc run --rm etl python -m benchmarks.run_cluster summarize
```

| Output | Contents |
| --- | --- |
| `results/cloud/cluster_runs.csv` | Per-run timings with warm-up flags |
| `results/cloud/summary.json` | Medians, min–max ranges, speedup, and parallel efficiency |
| `results/cloud/cluster_scaling.png` | Cleaning/aggregation and full-pipeline timings |
| `results/cloud/<trial_id>/` | Configuration, pipeline report, log, and task-host evidence |
| `/srv/taxi-shared/events/<trial_id>/` | Spark event log |

For the cleaning and aggregation stage, divide the one-worker median by the two-worker median to get speedup. Divide this ratio by two for parallel efficiency. Throughput is input rows divided by stage time. Compare stage and full-pipeline medians alongside the observed min–max ranges. OS, NFS, and database caches warm naturally in this setup.

## Benchmark SQL and check the dashboard

From control, use the final verified full-month dataset for the query benchmark:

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

The runner measures three time windows, all zones and a fixed zone, and both SQL implementations. It checks equivalent results and records 20 times per case, for 240 timings. It writes CSV, Markdown and JSON summaries, plans, spatial checks, and figures under `results/cloud-query/`. The query-only runner does not capture the full machine configuration, so save the cluster trial config and the control host's environment record alongside it.

Start the dashboard once timing is complete:

```bash
dc up -d app
dc ps
```

Open [Streamlit](http://localhost:8501) over the SSH tunnel. Select the published cloud dataset and check the date/hour filters, zone comparison, and nearby zones. The last view reports totals for each matching whole zone.

## Save evidence and stop the lab

On each host, record its environment. Set `hostRole` to `control`, `worker-1`, or `worker-2` as appropriate.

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

Confirm the formal trials and SQL result checks passed. Save the cluster UI and dashboard captures, host environment files, and console instance details separately. Keep `.env.cloud` and the private SSH key out of the evidence archive.

Package the run records and Spark events on control:

```bash
cd ~/taxi
sudo tar -czf /tmp/taxi-cloud-evidence.tar.gz -C "$PWD" results/cloud results/cloud-query results-master-state.json -C /srv/taxi-shared events
sudo chmod a+r /tmp/taxi-cloud-evidence.tar.gz
```

Download and inspect the archive from local PowerShell:

```powershell
New-Item -ItemType Directory -Force -Path '.\results\aws-downloaded' | Out-Null
scp -i $sshKey "ubuntu@${controlPublic}:/tmp/taxi-cloud-evidence.tar.gz" '.\results\aws-downloaded\'
tar -tzf '.\results\aws-downloaded\taxi-cloud-evidence.tar.gz'
```

Before stopping or terminating the project instances, confirm the local copies open and back up the database separately if you need to reuse it. Check for leftover volumes, snapshots, and allocated addresses in the project region. Stopped instances can retain billable EBS storage. [EC2 instance lifecycle](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/ec2-instance-lifecycle.html)

## Troubleshooting

| Symptom | Check first |
| --- | --- |
| SSH timeout | Public IP, subnet internet gateway, SSH source CIDR, instance state |
| Worker missing from master | Security group self-reference, `MASTER_PRIVATE_IP`, and `dc logs worker` |
| Driver unreachable or JDBC timeout | Private control address, Spark driver ports 39001/39002, and PostgreSQL port 55432 |
| Input missing or Parquet write fails | NFS source and export permissions on both workers, plus the `/project/data/shared` container mount |
| Database unhealthy | `PGHOST`, password, port, listen address, and `dc logs db` |
| Container exits with code 137 | Executor and driver heap, host memory, and competing services |
| Two registered workers but tasks on one | Available executor resources, scan partitions, and task hosts in the event log |
| Repeated IDs or inconsistent inputs | Check that the CSV contains only one suite and that each trial reads the same source checksum |
