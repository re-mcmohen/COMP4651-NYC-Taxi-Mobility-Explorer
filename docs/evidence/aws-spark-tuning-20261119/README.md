# Spark tuning trial records

We collected these files on four EC2 hosts on 2026-11-19. See [the tuning results](../../SPARK_TUNING_RESULTS.md) for the workloads, measured differences, and reproduction commands.

- [screen.csv](screen.csv) contains 210 timed Spark screening runs, with task counts and phase timings. [Screening medians](screen-medians.csv)
- [pipeline.csv](pipeline.csv) contains 18 timed runs from startup to publication, with task counts and phase timings. [Candidate selection](selection.json)
- [pilot.csv](pilot.csv) records four pilot runs. [summary.json](summary.json) gives medians and ranges by configuration.
- [verified-configs.json](verified-configs.json) records settings as checked against JVM environment and Spark SQL events. [Original events, pipeline reports, and logs](spark-tuning-full.tar.gz)
- [environment.json](environment.json) and `vmstat-*.txt` record host settings and system samples. [Checksums](provenance.json)
- [Spark parameter timings](spark-parameters.png) and [end-to-end timings](spark-pipeline.png) summarize the two sets of measurements.
