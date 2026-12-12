# Notebook screenshots

These captures accompany the existing SQL and notebook exports. Dates in filenames are capture dates; a cell's execution can be earlier. The pipeline header supplies its displayed run date and time.

## Completed DLT run

![Completed pipeline with separate Fire Calls and Fire Incidents medallion paths.](images/dlt-completed.png)

Original capture: `Screenshot 2026-01-22 172418.png`. The run header shows **22 January 2026, 5:23 PM**, status **Completed**. Fire Calls has Bronze, Silver and three Gold outputs for call-type counts, average delay by call type/city and call-type/city counts. Fire Incidents has its own Bronze, Silver and positive-injury Gold chain.

The original source panel identifies `Complex_CaseStudy_DeltaLiveTables`; that panel is excluded from the public crop because it contains workspace identity details. The graph supports historical completion, but its counters do not substitute for querying and reconciling the tables. This is not a newly executed run.

## Batch SQL

![Batch SQL cell creating fire_calls_delta.](images/batch-delta-created.png)

Original capture: `Screenshot 2026-01-27 001524.png`. The SQL and DBFS target match [delta_tables.sql](../src/delta_tables.sql) and the [simple notebook](../notebooks/simple_deltatables.html). The successful-cell indicator accompanies `CREATE OR REPLACE TABLE ... USING DELTA`. “No rows returned” describes command output, not dataset size.

## Revised Bronze SQL

![Bronze CSV ingestion with Delta column mapping.](images/bronze-column-mapping.png)

Original capture: `Screenshot 2026-01-27 015323.png`. Column-mapping properties match [dlt_pipeline.sql](../src/dlt_pipeline.sql) and the revised `Complex_CaseStudy_DeltaLiveTables (1).html` supplied locally. The earlier export lacks several schema corrections; the two exports are not identical.

## Selection and cropping

The local search reviewed 731 images across Downloads and the screenshot directory. These three captures directly support this implementation. Earlier error screenshots remain local troubleshooting context. Assignment/sample images embedded in the DOCX were excluded because they do not evidence this notebook's execution. Taxi and food-delivery pipeline images relate to other exercises.

To reproduce the crops on Windows:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/prepare_screenshots.ps1 -SourceDirectory 'C:\path\to\original-screenshots'
```

This uses System.Drawing to copy rectangular pixel regions into PNGs without rescaling or generative editing. The [manifest](images/manifest.json) stores original and output hashes and crop coordinates as `[x, y, width, height]`. No absolute local paths or account identifiers are included.
