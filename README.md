# Databricks Fire Incidents Case Study

A learning project using San Francisco fire-call and incident CSVs to explore batch SQL, incremental file ingestion and declarative Bronze–Silver–Gold tables. These are three implementations of the datasets, rather than one production deployment.

## A saved completed pipeline run

![Databricks run marked Completed on 22 January 2026, with Fire Calls and Fire Incidents Bronze, Silver and Gold branches.](docs/images/dlt-completed.png)

The recovered screenshot records `Sffd_Pipeline` completed on **22 January 2026 at 5:23 PM**, as displayed in the original capture. Fire Calls flows into three Gold aggregates; Fire Incidents has its own Bronze, Silver and Gold chain. This is a historical training run, not a new execution or a benchmark.

[View full size](docs/images/dlt-completed.png) · [Screenshot walkthrough](docs/notebook-screenshots.md) · [Portfolio case study](https://kpranathi.in/projects/fire-incidents.html)

## Implementations

| Approach | Source | Notebook export | What it covers |
| --- | --- | --- | --- |
| Batch SQL | [delta_tables.sql](src/delta_tables.sql) | [Simple Delta tables](notebooks/simple_deltatables.html) | CSV views, type/date conversions, Delta materialization and analytical queries |
| Incremental files | [streaming_pipeline.py](src/streaming_pipeline.py) | [Auto Loader](notebooks/medium_autoloader.html) | Explicit schemas, Auto Loader reads and checkpointed Delta writes |
| Declarative layers | [dlt_pipeline.sql](src/dlt_pipeline.sql) | [Complex DLT](notebooks/complex_dlt.html) | Bronze ingestion, Silver aliases and Gold counts, average delays and injury totals |

Download the HTML exports and open them in a browser to follow the saved cells and results. The exports reference Databricks-hosted frontend assets, so an internet connection may be needed. The screenshots can be viewed directly on GitHub.

## Batch table creation

![Successful SQL cell creates fire_calls_delta using Delta from the fire_calls view at the explicit stage1_spark location.](docs/images/batch-delta-created.png)

Captured on 27 January 2026, this cell matches the simple notebook's Delta write. The DDL output says “No rows returned”; it is not a count of ingested records. The notebook also contains saved analytical query results.

## Source headers and the Bronze layer

![Revised Bronze SQL enables Delta column mapping and reads CSV input with header and inferSchema set to true.](docs/images/bronze-column-mapping.png)

The revised DLT source enables `delta.columnMapping.mode = name` for source headers containing spaces. Fire Calls Silver aliases fields such as `Call Number` and retains `City`; Fire Incidents Silver aliases `Fire Injuries` as `Fire_Injuries`. This matches the revised local notebook export and the SQL already committed in this repository.

## Environment and execution scope

The examples expect externally staged CSVs in environment-specific DBFS paths:

```text
dbfs:/FileStore/tables/sfdatasets/landing/sffirecalls
dbfs:/FileStore/tables/sfdatasets/landing/sffireincidents
```

They use the San Francisco fire-call and incident datasets referenced by the training exercise. Dataset files, runtime configuration, permissions and compute are not bundled here. Batch and streaming cells require a suitably configured Databricks environment; DLT definitions require a configured pipeline. Historical DBFS and metastore assumptions need checking before attempting a run in a different workspace.

## Remaining work

- Document exact inputs, runtime, permissions and configurable paths to reproduce the historical run.
- Validate CSV headers against the streaming schemas; the Python reads do not explicitly set `header=true`.
- Reconcile Gold values against known inputs and add automated quality tests.
- Define business keys and duplicate, replay and correction policies.
- Test streaming stop/restart behavior using the same checkpoints.
- Measure throughput, latency and cost on a documented workload before making performance claims.
- Add scheduling and operational monitoring if the examples are extended into a deployment.

The completed graph demonstrates historical DLT execution. It does not establish production operation, fault-tolerant recovery, exactly-once business semantics or validated aggregate correctness.

## Screenshot provenance

The three images are lossless crops of original notebook captures. No SQL, status, results or graph nodes were generated, recolored or replaced. The pipeline crop excludes the workspace identity panel. [manifest.json](docs/images/manifest.json) records original filenames, SHA-256 hashes and crop rectangles; [prepare_screenshots.ps1](scripts/prepare_screenshots.ps1) reproduces the crops from the local originals. Original screenshots remain private local files.
