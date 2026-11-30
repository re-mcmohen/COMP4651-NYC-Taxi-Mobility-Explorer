# EC2 scaling trial records

These records cover the four-host Spark experiment on 2026-11-19. The [results page](../../AWS_SCALING_FOLLOWUP.md) describes the workloads and how to rerun them.

- [runs.csv](runs.csv) contains 36 timed trials and one warm-up. [summary.json](summary.json) and [scaling.png](scaling.png) show medians and min–max ranges.
- [inputs.json](inputs.json) lists sizes, row counts, and checksums for the original and sharded inputs. [preparation_repeats.json](preparation_repeats.json) records preparation times.
- [published_checks.json](published_checks.json) compares the hourly zone groups of all 24 full-pipeline batches against the same-day two-worker baseline.
- `trials/` contains per-run configuration, pipeline timings and data checks, and Spark task-host and scan records.
- [environment.json](environment.json) and `vmstat-*.txt` record host settings and system samples.
- [scaling-full.tar.gz](scaling-full.tar.gz) contains the original Spark events and job logs. Its checksum was checked against the archive on the control host. [Checksums](provenance.json)
