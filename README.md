# Healthcare Lakehouse on Databricks

An end-to-end, configurable PySpark medallion pipeline for healthcare data. It ingests data from files, Delta tables, BigQuery, and JDBC sources (including Oracle and SAP HANA), then applies healthcare data quality and business rules across Bronze, Silver, Gold, and Platinum Delta tables.

The repository includes a synthetic-data configuration so you can run the complete pipeline without a source system or real patient data. The sample records are fictional and are for development only.

## Architecture

```text
CSV / Parquet / Delta / BigQuery / Oracle JDBC / SAP HANA JDBC
                              |
                              v
Bronze: append-only source rows + ingestion timestamp, source, batch, hash
                              |
                              v
Silver: standardized, typed, deduplicated entities + quarantine tables
                              |
                              v
Gold: encounter and claims facts + daily utilization and payer metrics
                              |
                              v
Platinum: monthly utilization, revenue-cycle, and data-quality marts
```

| Layer | Tables | Purpose |
| --- | --- | --- |
| Bronze | `bronze_patients`, `bronze_encounters`, `bronze_providers`, `bronze_claims` | Retain source records and ingestion lineage. |
| Silver | `silver_*`, `silver_quarantine_*` | Normalize configured source columns, cast healthcare fields, remove duplicate keys, and isolate invalid rows. |
| Gold | `gold_encounter_fact`, `gold_claims_fact`, `gold_utilization_daily`, `gold_claims_by_payer` | Create conformed encounter/claim facts and operational metrics. Patient identifiers are tokenized before entering Gold. |
| Platinum | `platinum_monthly_utilization`, `platinum_revenue_cycle`, `platinum_data_quality` | Publish aggregated reporting tables for analytics and dashboards. |

## Run the synthetic demo

Prerequisites: a Databricks workspace with Unity Catalog enabled, Databricks CLI with Asset Bundles support, and permission to create jobs and tables in the selected catalog.

1. Install/configure the Databricks CLI and authenticate to your workspace.
2. Set `catalog` and `node_type_id` in `databricks.yml` for your workspace and cloud.
3. Validate and deploy the bundle:

   ```bash
   databricks bundle validate -t dev
   databricks bundle deploy -t dev
   databricks bundle run healthcare_lakehouse -t dev
   ```

The job reads `config/demo.json`, creates the configured schema, seeds fictional source rows, and rebuilds Silver/Gold/Platinum tables. The Spark code can also be run directly as a Databricks job with `src/lakehouse_pipeline.py --config config/demo.json`.

## Connect real sources

Copy `config/connected_sources.example.json` to a workspace-managed configuration location and update the table names, column mappings, and secret references. Set `--config` to that configuration for a job task. Do not put credentials, real PHI, or production secrets in Git.

Supported source formats:

* `csv`, `parquet`, and `delta`: set `path` (or `paths`) and optional `options`.
* `bigquery`: set `table` and optional connector `options`. Install/configure the compatible Spark BigQuery connector and Google Cloud credentials on the cluster.
* `jdbc`: set `url`, `dbtable`, `driver`, and options. Oracle/SAP JDBC drivers and network connectivity must be configured on the cluster.

Any option value may reference a Databricks secret using `secret://<scope>/<key>`. The patient-token salt must also be stored as a Databricks secret for connected sources:

```json
"token_salt_secret": "secret://healthcare-prod/patient-token-salt"
```

Use source column mappings (`column_map`) to translate source-specific fields to the canonical names in the example configuration. The pipeline intentionally fails on missing source tables, missing required canonical fields, unsupported source formats, or unresolved secrets rather than silently producing incomplete results.

## Healthcare data handling

Bronze retains raw source values and must be access-restricted. Silver retains only the configured canonical entity fields; rejected rows are written to restricted `silver_quarantine_*` tables with a validation reason. Gold omits the direct patient ID and uses a salted SHA-256 token; the salt must be kept in a Databricks secret and protected from analysts. Platinum contains aggregated measures.

Before using real data, configure Unity Catalog ownership, least-privilege grants, auditing, retention/deletion, encryption, row/column policies, and approved de-identification controls for your organization. This sample is an engineering scaffold, not a HIPAA compliance certification or a substitute for a privacy/security review. Never use the demo salt or sample data for production.

## Configuration and business rules

`config/demo.json` is the runnable default. The source configuration defines the source format, table/path/options, and optional source-to-canonical `column_map`. Entity rules in `src/lakehouse_pipeline.py` define required keys and allowed Silver fields:

* Patients: require patient ID and birth date; reject future birth dates.
* Encounters: require encounter ID, patient ID, and encounter date.
* Providers: require provider ID.
* Claims: require claim ID and encounter ID; reject negative billed or paid amounts.
* All entities: latest ingested record wins per business key; invalid rows are quarantined.
* Gold metrics include patient age bands, encounter volume/charges, payer reimbursement, and denied-claim rates.

## Local checks

The repository intentionally does not vendor Databricks or PySpark dependencies. You can validate configuration syntax without a Spark installation:

```bash
python src/lakehouse_pipeline.py --config config/demo.json --validate-only
python -m py_compile src/lakehouse_pipeline.py
python -m unittest discover -s tests
```
