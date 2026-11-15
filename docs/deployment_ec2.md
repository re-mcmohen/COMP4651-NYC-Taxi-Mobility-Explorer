# EC2 deployment preparation

For the AWS Academy three-host experiment, follow the [step-by-step guide](AWS_ACADEMY_EXPERIMENT_GUIDE.md). It includes a separate host-network Compose file, shared NFS setup, and a 1/2-worker measurement collector. These cloud instructions are not proof of a completed deployment.

The three-host path in `deploy/aws/compose.yaml` was executed on three Ubuntu 24.04 EC2 instances on 2026-11-15. See [measured results and evidence](AWS_EXPERIMENT_RESULTS.md). The original single-host Compose/overlay examples below remain separate configuration paths, not newly verified by the three-host experiment. Windows local measurements remain distinct from the EC2 scaling measurements.

## Same application on one Linux EC2 instance

Use x86-64 Linux with Docker Engine + Compose. These images are pinned by digest; the Docker ETL image installs Java 17. Use a checkout inside your chosen `Group Proj` directory. PostgreSQL remains in `data/postgres-docker`, separate from the Windows-native `data/postgres` directory. Never open a Windows-native PostgreSQL data directory with a Linux server. Transfer source and original Parquet, or redownload inputs; use pg_dump/pg_restore for a database transfer.

Create `.env` from `.env.example` with a new password, then from the project directory:

```bash
docker compose build app etl
docker compose up -d db
docker compose --profile tools run --rm etl python -m scripts.download_data
docker compose --profile tools run --rm etl python -m scripts.import_zones
docker compose --profile tools run --rm etl python -m etl.run_pipeline
docker compose up -d app
docker compose --profile tools run --rm etl python -m pytest -q
docker compose --profile tools run --rm etl python -m benchmarks.run_all
```

The app and database bind to localhost. Access the app with an SSH tunnel (`ssh -L 8501:127.0.0.1:8501 ...`) and open `http://localhost:8501`. These are deployment instructions, not evidence that an EC2 instance has already been provisioned.

## One-host standalone Spark test

This separates master, two workers, driver and database processes while retaining a shared `/project` bind mount. It tests scheduling across worker containers, not multi-host scale-out.

```bash
docker compose --profile cluster up -d db spark-master spark-worker-a spark-worker-b
docker compose -f compose.yaml -f compose.cluster.yaml --profile tools --profile cluster run --rm --use-aliases etl python -m etl.run_pipeline --dataset yellow-2024-01-cluster
```

The driver runs in client mode at hostname `etl`. Do not use `localhost` as the JDBC host or the driver host: workers must reach both. All workers and the driver use the same image, Python/Spark versions, shared input/output paths and PostgreSQL JDBC JAR.

## Multiple EC2 instances

1. Run PostgreSQL and Spark master on private addresses. Run identical ETL images on every worker host, with `spark-class org.apache.spark.deploy.worker.Worker --host <worker-private-ip> ... spark://<master-private-ip>:7077`. Docker host networking on Linux is one practical way to preserve reachability; do not expose these services publicly.
2. Mount shared storage (for example EFS) at the **same project subdirectory on every node**, such as `/project/data/shared`. Keep original inputs, processed output and Spark event artifacts within that project mount. Set `TAXI_INPUT_URI=file:///project/data/shared/raw/yellow_tripdata_2024-01.parquet`, `TAXI_OUTPUT_URI=file:///project/data/shared/processed`.
3. Set `SPARK_MASTER=spark://<master-private-ip>:7077`, `PGHOST=<database-private-ip>`, `PGPORT=5432`, `SPARK_DRIVER_HOST=<driver-private-ip>`, `SPARK_DRIVER_BIND_ADDRESS=0.0.0.0`, `SPARK_LOCAL_IP=<driver-private-ip>` on the driver. Worker scratch directories belong under that worker's project directory. The code uses Spark SQL expressions, bounded metadata collects, partitioned Parquet and partition-limited JDBC writes; no entire trip dataset is collected to the driver.
4. Permit worker/master/driver/database traffic only between the project security groups. Before testing, assign fixed RPC/block-manager ports if required by firewall policy (`SPARK_DRIVER_PORT`, `SPARK_BLOCKMANAGER_PORT`). Executor memory/cores and total cores use `SPARK_EXECUTOR_MEMORY`, `SPARK_EXECUTOR_CORES`, `SPARK_CORES_MAX`. The stock local Compose profile is not a multi-host network configuration.
5. Verify a small batch first: master UI lists both hosts, job stages execute on both workers, workers read the shared input, JDBC reaches PostgreSQL, and detail/aggregate checks pass. Then run the identical benchmark configurations at 1 and 2+ workers, recording CPU, memory, network, storage, image digests and cost separately.

URI configuration also permits S3-compatible Spark paths, but `s3a://` needs Hadoop 3.4.1-compatible `hadoop-aws` and AWS SDK connector JARs on driver and workers (`SPARK_EXTRA_JARS`), plus an instance role and Spark Hadoop credential-provider configuration. Those connectors are not bundled or tested. The EFS/shared-filesystem path needs no S3 connector and keeps project data physically within the mounted project directory.
