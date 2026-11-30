# Team plan for the November presentation

This is the team's November 2026 planning record. The presentation plan used a November 15, 23:59 slide deadline and an internal upload target of 21:00, in Hong Kong time. The timetable below records the plan, not a submission receipt. [Full original schedule in Chinese](https://github.com/re-mcmohen/COMP4651-NYC-Taxi-Mobility-Explorer/blob/f183462fc1dba78bd140b4977812e0fed97339a4/TEAM_EXECUTION_PLAN.md)

## Presentation roles

Each member was assigned three pages and approximately three minutes.

| Speaker | Pages | What to cover |
| --- | --- | --- |
| B | 1–3 | Project question, example use case, TLC data, and cleaning rules |
| A | 4–6 | Data flow, implementation choices, and a 60–90 second demonstration |
| C | 7–9 | Experiment controls, batch timings, and paired SQL results |
| D | 10–12 | Project contributions, trade-offs, limitations, and conclusions |

A owned the working pipeline and demo. B verified the data definitions and reported counts. C owned the benchmark settings, logs, and figures. D maintained the shared slides, checked the app independently, and coordinated rehearsal and submission.

## Handoffs

| Time (UTC+8) | Target |
| --- | --- |
| Nov 14, 18:30 | Check the first Spark → PostGIS → Streamlit run. |
| Nov 14, 21:30 | Share the runnable version and benchmark entry points. |
| Nov 15, 11:30 | Decide which measured workloads and demo features can be shown. |
| Nov 15, 14:00 | Freeze the experiment results and captures for slides. |
| Nov 15, 15:30 | Assemble the first deck and rehearse. |
| Nov 15, 18:00 | Finish corrections and produce a deliverable draft. |
| Nov 15, 20:30 | Freeze the final deck and export a backup. |
| Nov 15, 21:00–22:00 | Upload, check that the uploaded file opens, and save the receipt. |

Keep the map and time filters, one zone comparison, a nearby-zone check, and the two core benchmarks in the demonstration. Use a recording and screenshots from the same published batch if the live demo is unavailable. For the benchmark slides, show only workloads with recorded measurements. Mark an unreplicated run as preliminary.

## After the slides

Finish the remaining checks and experiment repeats, then use the measured configuration and figures in the report. Before December 1, reproduce the setup from the repository, check the PDF and ZIP, and review the figures and sources together. See the [implementation plan](IMPLEMENTATION_PLAN.md) for the technical work and the [README](README.md) for the measured results.
