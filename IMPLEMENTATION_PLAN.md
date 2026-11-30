# Implementation plan

This is the original project plan from November 2026. The [team schedule](TEAM_EXECUTION_PLAN.md) records the slide handoff. Use the [README](README.md) and linked measurement notes for the delivered implementation and results. [Full original plan in Chinese](https://github.com/re-mcmohen/COMP4651-NYC-Taxi-Mobility-Explorer/blob/f183462fc1dba78bd140b4977812e0fed97339a4/IMPLEMENTATION_PLAN.md)

## Work packages

| Stage | Work | Completion check |
| --- | --- | --- |
| P0 | Agree on the January 2024 scope, interfaces, and the local Spark, Java, and JDBC setup. | A small Spark job can write to PostGIS. |
| P1 | Download TLC trips, the zone lookup, and boundaries. Record sources, schemas, and checksums. | Validate required fields, zone IDs, and the boundary CRS. |
| P2 | Implement cleaning, deterministic nested sampling, and date/hour/zone aggregation. | Check rejection counts, group totals, and weighted means on a small batch. |
| P3 | Set up PostGIS, implement filtered SQL and nearby-zone lookup, and publish batches in a transaction. | Compare detail and aggregate results, reconcile mapped and unmapped trips, and rerun a dataset ID. |
| P4 | Build the map, time trends, zone comparison, and nearby search. | Verify that views share the same filters and that nearby searches return complete zone totals. |
| P5 | Run the full month and benchmark batch and SQL performance. | Keep the configuration, per-run CSVs, reconciliation checks, plots, and timing boundaries. |
| P6 | Prepare the presentation, report, and reproduction instructions. | Have another member follow the setup and check the results. |
| P7 | Review the source ZIP and report PDF before submission. | Include the code, configuration examples, and setup steps. Exclude credentials, downloaded inputs, and database files. |

The first milestone was a small-sample Spark → PostGIS → Streamlit run. The group prioritized this path before adding the remaining dashboard views or timing full datasets.

## Planned evaluation

| Question | Workloads and checks |
| --- | --- |
| How does processing time change with data size? | Run three distinct deterministic samples with the same cleaning rules. Record actual input and accepted rows and time Spark startup, processing, writes, and publication separately. |
| When does pre-aggregation help? | Pair the detail GROUP BY and pre-aggregated SUM for an hour, a day, and the full date range, with and without a fixed zone. Check equivalent output before collecting latency. |
| Does the nearby search match the intended spatial definition? | Check two known locations at 0.5, 2, and 5 km. Confirm that larger radii contain the zones returned at smaller radii and report totals for complete zones. |

Use fixed inputs and parameters per comparison. Record the machine, Spark resources, database and application cache conditions, repetitions, and result-fetch boundary. Preserve the actual run outputs when results vary. The [Windows validation notes](docs/validation.md) give the final local sample sizes and workload definitions.

## Ownership and timeline

A owns the core implementation and runtime commands. B verifies source data and statistical definitions. C runs benchmarks and reviews the results. D independently checks setup, coordinates the presentation, and prepares the submission. The team scheduled initial implementation and evidence collection for November 14–15, implementation and experiment follow-up for November 16–23, report drafting for November 24–27, and reproduction and packaging checks for November 28–30. The course report and source code deadline is December 1, 2026 at 23:59.
