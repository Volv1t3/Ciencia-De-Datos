# Kestra Bronze ingestion

[Project home](../../../../README.md) · **Bronze ingestion** · [dbt transformations](../../dbt/ssd_failure_prediction/README.md)

This directory contains the source-controlled ingestion flow and its streaming
CSV preparation helper:

- [`bronze_ingestion.yml`](bronze_ingestion.yml) defines orchestration, Snowflake
  DDL, staging, merge, retries, validation, and worker concurrency.
- [`prepare_bronze.py`](prepare_bronze.py) validates ZIP members and source
  schemas, then emits bounded daily CSV files without materializing an entire
  year in local memory.

## Execution DAG

```mermaid
flowchart TD
    I[Manual dataset and optional date-range input] --> DDL[Create or verify file format, stage, and Bronze tables]
    DDL --> P[Plan month-pair partitions]
    P --> W{Up to six partition workers}
    W --> E[Extract one validated day]
    E --> U[PUT daily CSV to internal stage]
    U --> C[Delete local daily temporary file]
    C -->|next day in worker| E
    C --> M[MERGE staged rows into selected Bronze table]
    M --> R[Reconcile staged keys against Bronze]
    R --> S[Remove execution stage prefix]
```

Each partition worker processes its assigned days sequentially, while up to six
independent month-pair partitions run concurrently. Table creation, upload,
merge, and reconciliation occur in Snowflake; ZIP validation and daily CSV
extraction occur in the Kestra container.

## Inputs and destinations

| Dataset input | Landing archive | Bronze table |
| --- | --- | --- |
| `smart_2018` | `smartlog2018ssd.zip` | `SMART_2018_RAW` |
| `smart_2019` | `smartlog2019ssd.zip` | `SMART_2019_RAW` |
| `failure_labels` | `ssd_failure_label.csv.zip` | `SSD_FAILURE_LABEL_RAW` |

Bronze preserves each CSV row as a source-faithful `VARIANT` object and adds
archive, member, row-number, date, SHA-256, and ingestion-time lineage.

All three Bronze tables share this physical schema:

| Column | Snowflake type | Description |
| --- | --- | --- |
| `SOURCE_ARCHIVE` | `VARCHAR` | Landing ZIP filename |
| `SOURCE_FILE` | `VARCHAR` | CSV member path inside the archive |
| `SOURCE_ROW` | `NUMBER` | Source row number used in the merge key |
| `SOURCE_DATE` | `DATE` | Date inferred for a daily SMART member; may be null for labels |
| `SOURCE_SHA256` | `VARCHAR` | SHA-256 of the source-faithful JSON object |
| `RAW_RECORD` | `VARIANT` | Original CSV field names and text values represented as an object |
| `INGESTED_AT` | `TIMESTAMP_LTZ` | Insert/update timestamp, defaulting to the current time |

The two SMART inputs have 105 CSV columns: `disk_id`, `ds`, `model`, and 51
normalized/raw SMART pairs. The label input has `model`, `failure_time`, and
`disk_id`. `prepare_bronze.py` rejects unexpected member schemas, row widths,
encodings, dates, and hidden archive metadata before upload.

## Trigger, retries, and historical backfill

The flow is triggered manually because the authenticated Alibaba/Tianchi source
does not expose a stable API or download endpoint. Once an archive is placed in
the read-only landing directory, ingestion is automated.

Deterministic errors—missing ZIPs, unexpected schemas, malformed rows, invalid
UTF-8, or invalid date ranges—fail immediately. Transient Snowflake DDL, upload,
and merge failures use bounded retries. Final reconciliation fails the execution
if staged rows are absent from Bronze.

SMART backfills use inclusive `requested_start_date` and
`requested_end_date` values in `YYYY-MM-DD` format. Replaying a day or range is
safe because the merge key `(SOURCE_ARCHIVE, SOURCE_FILE, SOURCE_ROW)` inserts
new rows, leaves identical rows unchanged, and updates content only when the
source hash changes.

## Execution

Import `bronze_ingestion.yml` through Kestra after source changes. A mounted YAML
file is editable inside the container, but a bind mount does not automatically
register or update a flow in Kestra.

For environment setup, ports, secrets, and Snowflake bootstrap requirements,
return to the [project README](../../../../README.md). After Bronze is populated,
continue with the [dbt project](../../dbt/ssd_failure_prediction/README.md).

PSet4: los ZIP se comparten desde `../pset_2/src/res/data/raw`, no se copian al raw local. El flow está en `ssd_failure_prediction.pset4`. El runner `datos_end_to_end` añade dbt y Spark. Ver `docs/06_demo_datos.md` desde la raíz PSet4.

### PAT y cuentas con MFA

Las tareas JDBC de Bronze usan `SECRET_SNOWFLAKE_PAT`, base64 del token_secret de `SNOWFLAKE_EDA_PAT`. No usan `SECRET_SNOWFLAKE_PASSWORD`. La copia base64 debe actualizarse al rotar el PAT. El nombre del token en Snowflake no es su token_secret. El flow `verificar_snowflake.yml` permite comprobarlo con SELECT 1. Recrear el contenedor Kestra e importar los YAML tras modificar la configuración. dbt y Snowpark Connect también prefieren `SNOWFLAKE_EDA_PAT` en el campo password.
