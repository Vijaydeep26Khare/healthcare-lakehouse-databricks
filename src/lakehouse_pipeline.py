#!/usr/bin/env python3
"""Healthcare medallion pipeline entry point for Databricks Spark jobs."""

from __future__ import annotations

import argparse
import json
import re
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


ENTITIES = {"patients", "encounters", "providers", "claims"}
IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
SECRET_URI = re.compile(r"^secret://([^/]+)/(.+)$")
SOURCE_FORMATS = {"synthetic", "csv", "parquet", "delta", "bigquery", "jdbc"}

ENTITY_FIELDS = {
    "patients": {
        "patient_id": ("string", True),
        "birth_date": ("date", True),
        "sex": ("string", False),
        "postal_code": ("string", False),
        "insurance_type": ("string", False),
    },
    "encounters": {
        "encounter_id": ("string", True),
        "patient_id": ("string", True),
        "provider_id": ("string", False),
        "encounter_date": ("date", True),
        "encounter_type": ("string", False),
        "diagnosis_code": ("string", False),
        "total_charge": ("decimal(18,2)", False),
        "encounter_status": ("string", False),
    },
    "providers": {
        "provider_id": ("string", True),
        "specialty": ("string", False),
        "department": ("string", False),
    },
    "claims": {
        "claim_id": ("string", True),
        "encounter_id": ("string", True),
        "payer": ("string", False),
        "billed_amount": ("decimal(18,2)", False),
        "paid_amount": ("decimal(18,2)", False),
        "claim_status": ("string", False),
        "claim_date": ("date", False),
    },
}

BUSINESS_KEYS = {
    "patients": ["patient_id"],
    "encounters": ["encounter_id"],
    "providers": ["provider_id"],
    "claims": ["claim_id"],
}


def _check_identifier(value: Any, label: str) -> None:
    if not isinstance(value, str) or not IDENTIFIER.fullmatch(value):
        raise ValueError(f"{label} must be a simple SQL identifier; got {value!r}")


def _validate_config(config: dict[str, Any]) -> None:
    for key in ("catalog", "schema"):
        _check_identifier(config.get(key), key)

    sources = config.get("sources")
    if not isinstance(sources, list):
        raise ValueError("'sources' must be a list")

    found_entities: set[str] = set()
    all_synthetic = True
    for source in sources:
        if not isinstance(source, dict):
            raise ValueError("Each source must be a JSON object")
        entity = source.get("entity")
        if entity not in ENTITIES:
            raise ValueError(f"Unsupported entity {entity!r}; expected one of {sorted(ENTITIES)}")
        if entity in found_entities:
            raise ValueError(f"Only one source per entity is currently supported: {entity}")
        found_entities.add(entity)

        if not isinstance(source.get("source_name"), str) or not source["source_name"].strip():
            raise ValueError(f"Source {entity!r} requires a non-empty source_name")
        source_format = source.get("format")
        if source_format not in SOURCE_FORMATS:
            raise ValueError(f"Unsupported source format {source_format!r}")
        all_synthetic = all_synthetic and source_format == "synthetic"

        column_map = source.get("column_map", {})
        if not isinstance(column_map, dict):
            raise ValueError(f"{entity}.column_map must be an object")
        for target in column_map.values():
            _check_identifier(target, f"{entity}.column_map target")
        if len(set(column_map.values())) != len(column_map):
            raise ValueError(f"{entity}.column_map has multiple source columns mapped to one target")

        options = source.get("options", {})
        if not isinstance(options, dict):
            raise ValueError(f"{entity}.options must be an object")
        for key, value in options.items():
            if not isinstance(key, str) or not isinstance(value, (str, int, float, bool)):
                raise ValueError(f"{entity}.options values must be scalar")
            if any(word in key.lower() for word in ("password", "secret", "token")):
                if not isinstance(value, str) or not SECRET_URI.fullmatch(value):
                    raise ValueError(f"{entity}.options.{key} must use a Databricks secret:// reference")

        if source_format in {"csv", "parquet", "delta"} and not (
            source.get("path") or source.get("paths")
        ):
            raise ValueError(f"{entity} {source_format} source requires 'path' or 'paths'")
        if source_format == "bigquery" and not source.get("table"):
            raise ValueError(f"{entity} BigQuery source requires 'table'")
        if source_format == "jdbc":
            for key in ("url", "dbtable", "driver"):
                if not source.get(key):
                    raise ValueError(f"{entity} JDBC source requires {key!r}")
            for key in ("url", "dbtable", "driver"):
                value = source[key]
                if key == "url" and isinstance(value, str) and SECRET_URI.fullmatch(value):
                    continue
                if not isinstance(value, str) or not value:
                    raise ValueError(f"{entity} JDBC {key!r} must be a non-empty string")
        if source_format != "synthetic":
            all_synthetic = False

    missing = ENTITIES - found_entities
    if missing:
        raise ValueError(f"Missing required entity sources: {', '.join(sorted(missing))}")

    if all_synthetic:
        salt = config.get("demo_token_salt")
        if not isinstance(salt, str) or not salt:
            raise ValueError("Synthetic configuration requires a non-empty demo_token_salt")
    else:
        secret = config.get("token_salt_secret")
        if not isinstance(secret, str) or not SECRET_URI.fullmatch(secret):
            raise ValueError("Connected sources require token_salt_secret='secret://<scope>/<key>'")


def _load_config(path: str, catalog: str | None, schema: str | None) -> dict[str, Any]:
    config_path = Path(path)
    if not config_path.is_file():
        config_path = Path(__file__).resolve().parent.parent / path
    with config_path.open(encoding="utf-8") as config_file:
        config = json.load(config_file)
    if catalog:
        config["catalog"] = catalog
    if schema:
        config["schema"] = schema
    _validate_config(config)
    return config


def _resolve_secret(value: Any, dbutils: Any) -> Any:
    if isinstance(value, str):
        match = SECRET_URI.fullmatch(value)
        if match:
            return dbutils.secrets.get(scope=match.group(1), key=match.group(2))
    return value


def _source_options(source: dict[str, Any], dbutils: Any) -> dict[str, Any]:
    options = {key: _resolve_secret(value, dbutils) for key, value in source.get("options", {}).items()}
    for key in ("url", "dbtable", "driver"):
        if key in source:
            options[key] = _resolve_secret(source[key], dbutils)
    return options


def _synthetic_data(spark: Any, entity: str) -> Any:
    rows = {
        "patients": [
            ("P-1001", "1980-04-12", "F", "10001", "Commercial"),
            ("P-1002", "1955-09-30", "M", "10002", "Medicare"),
            ("P-1003", "2004-01-05", "F", "10003", "Commercial"),
            ("P-1004", "1972-11-21", "U", "10004", "Medicaid"),
            ("P-1005", "1991-07-08", "M", "10005", "Commercial"),
        ],
        "encounters": [
            ("E-2001", "P-1001", "PR-01", "2025-01-10", "Office", "I10", 210.00, "Complete"),
            ("E-2002", "P-1002", "PR-02", "2025-01-11", "Emergency", "J18.9", 1850.00, "Complete"),
            ("E-2003", "P-1003", "PR-01", "2025-01-12", "Office", "Z00.129", 145.00, "Complete"),
            ("E-2004", "P-1004", "PR-03", "2025-02-02", "Specialist", "E11.9", 425.00, "Complete"),
            ("E-2005", "P-1001", "PR-03", "2025-02-14", "Specialist", "I10", 390.00, "Complete"),
            ("E-2006", "P-1005", "PR-02", "2025-02-17", "Emergency", "R07.9", 1225.00, "Complete"),
            ("E-2007", "P-1002", "PR-01", "2025-03-01", "Office", "E78.5", 185.00, "Complete"),
            ("E-2008", "P-1003", "PR-03", "2025-03-04", "Specialist", "J45.909", 330.00, "Complete"),
        ],
        "providers": [
            ("PR-01", "Family Medicine", "Primary Care"),
            ("PR-02", "Emergency Medicine", "Emergency"),
            ("PR-03", "Cardiology", "Specialty Care"),
        ],
        "claims": [
            ("C-3001", "E-2001", "Northstar Health", 210.00, 175.00, "PAID", "2025-01-12"),
            ("C-3002", "E-2002", "Evergreen Plan", 1850.00, 1400.00, "PAID", "2025-01-14"),
            ("C-3003", "E-2003", "Northstar Health", 145.00, 0.00, "DENIED", "2025-01-15"),
            ("C-3004", "E-2004", "Community Care", 425.00, 300.00, "PAID", "2025-02-04"),
            ("C-3005", "E-2005", "Northstar Health", 390.00, 325.00, "PAID", "2025-02-16"),
            ("C-3006", "E-2006", "Evergreen Plan", 1225.00, 0.00, "DENIED", "2025-02-19"),
            ("C-3007", "E-2007", "Community Care", 185.00, 145.00, "PAID", "2025-03-03"),
        ],
    }
    columns = {
        "patients": ["patient_id", "birth_date", "sex", "postal_code", "insurance_type"],
        "encounters": [
            "encounter_id", "patient_id", "provider_id", "encounter_date",
            "encounter_type", "diagnosis_code", "total_charge", "encounter_status",
        ],
        "providers": ["provider_id", "specialty", "department"],
        "claims": [
            "claim_id", "encounter_id", "payer", "billed_amount", "paid_amount",
            "claim_status", "claim_date",
        ],
    }
    return spark.createDataFrame(rows[entity], columns[entity])


def _read_source(spark: Any, source: dict[str, Any], dbutils: Any) -> Any:
    source_format = source["format"]
    if source_format == "synthetic":
        return _synthetic_data(spark, source["entity"])

    reader = spark.read
    options = _source_options(source, dbutils)
    if source_format == "bigquery":
        return reader.format("bigquery").option("table", source["table"]).options(**options).load()
    if source_format == "jdbc":
        return reader.format("jdbc").options(**options).load()

    reader = reader.format(source_format).options(**options)
    if source.get("path"):
        reader = reader.load(source["path"])
    else:
        reader = reader.load(*source["paths"])
    return reader


def _table_name(catalog: str, schema: str, table: str) -> str:
    return f"`{catalog}`.`{schema}`.`{table}`"


def _save_table(dataframe: Any, table_name: str, mode: str) -> None:
    (
        dataframe.write.format("delta")
        .mode(mode)
        .option("overwriteSchema", "true")
        .saveAsTable(table_name)
    )


def _canonicalize(dataframe: Any, source: dict[str, Any]) -> Any:
    from pyspark.sql import functions as F

    mappings = source.get("column_map", {})
    aliases = [mappings.get(column, column) for column in dataframe.columns]
    if len(set(aliases)) != len(aliases):
        raise ValueError(
            f"Source {source['source_name']!r} has duplicate fields after applying column_map"
        )
    return dataframe.select(
        *[F.col(f"`{column}`").alias(alias) for column, alias in zip(dataframe.columns, aliases)]
    )


def _silver_entity(spark: Any, config: dict[str, Any], entity: str) -> tuple[Any, Any]:
    from pyspark.sql import Window, functions as F

    table = _table_name(config["catalog"], config["schema"], f"bronze_{entity}")
    raw = spark.table(table)
    raw = _canonicalize(raw, next(source for source in config["sources"] if source["entity"] == entity))

    available = set(raw.columns)
    missing = [
        name for name, (_, required) in ENTITY_FIELDS[entity].items()
        if required and name not in available
    ]
    if missing:
        raise ValueError(f"Bronze {entity} is missing required canonical columns: {', '.join(missing)}")

    expressions = []
    for name, (data_type, _) in ENTITY_FIELDS[entity].items():
        if name in available:
            value = F.col(f"`{name}`")
            if data_type == "string":
                value = F.when(F.trim(value.cast("string")) == "", F.lit(None)).otherwise(
                    F.trim(value.cast("string"))
                )
            if name in {"sex", "encounter_type", "encounter_status", "claim_status"}:
                value = F.upper(value)
            expressions.append(value.cast(data_type).alias(name))
        else:
            expressions.append(F.lit(None).cast(data_type).alias(name))

    metadata = ["_ingested_at", "_source_name", "_batch_id", "_record_hash"]
    absent_metadata = set(metadata) - available
    if absent_metadata:
        raise ValueError(f"Bronze {entity} is missing ingestion metadata: {sorted(absent_metadata)}")
    standardized = raw.select(*expressions, *[F.col(name) for name in metadata])

    invalid_reason = F.lit(None).cast("string")
    for name, (_, required) in ENTITY_FIELDS[entity].items():
        if required:
            invalid_reason = F.when(F.col(name).isNull(), F.lit(f"missing_{name}")).otherwise(invalid_reason)
    if entity == "patients":
        invalid_reason = F.when(
            F.col("birth_date") > F.current_date(), F.lit("future_birth_date")
        ).otherwise(invalid_reason)
    if entity == "claims":
        invalid_reason = F.when(
            (F.col("billed_amount") < 0) | (F.col("paid_amount") < 0),
            F.lit("negative_claim_amount"),
        ).otherwise(invalid_reason)

    checked = standardized.withColumn("_dq_reason", invalid_reason)
    quarantine = checked.filter(F.col("_dq_reason").isNotNull())
    valid = checked.filter(F.col("_dq_reason").isNull()).drop("_dq_reason")
    window = Window.partitionBy(*BUSINESS_KEYS[entity]).orderBy(
        F.col("_ingested_at").desc(), F.col("_record_hash").desc()
    )
    deduplicated = (
        valid.withColumn("_row_number", F.row_number().over(window))
        .filter(F.col("_row_number") == 1)
        .drop("_row_number")
    )
    return deduplicated, quarantine


def _patient_token_expression(patient_id_column: str, salt: str) -> Any:
    from pyspark.sql import functions as F

    return F.sha2(F.concat(F.lit(salt), F.col(patient_id_column).cast("string")), 256)


def _build_analytics(spark: Any, config: dict[str, Any], salt: str) -> None:
    from pyspark.sql import functions as F

    catalog, schema = config["catalog"], config["schema"]
    table = lambda name: _table_name(catalog, schema, name)
    encounters = spark.table(table("silver_encounters")).alias("e")
    patients = spark.table(table("silver_patients")).alias("p")
    providers = spark.table(table("silver_providers")).alias("d")

    encounter_fact = (
        encounters.join(patients, F.col("e.patient_id") == F.col("p.patient_id"), "left")
        .join(providers, F.col("e.provider_id") == F.col("d.provider_id"), "left")
        .select(
            F.col("e.encounter_id"),
            _patient_token_expression("e.patient_id", salt).alias("patient_token"),
            F.col("e.provider_id"),
            F.col("d.specialty").alias("provider_specialty"),
            F.col("d.department").alias("department"),
            F.col("e.encounter_date"),
            F.year("e.encounter_date").alias("encounter_year"),
            F.month("e.encounter_date").alias("encounter_month"),
            F.col("e.encounter_type"),
            F.col("e.diagnosis_code"),
            F.col("e.encounter_status"),
            F.col("e.total_charge"),
            F.floor(F.months_between(F.col("e.encounter_date"), F.col("p.birth_date")) / 12)
            .cast("int").alias("patient_age_at_encounter"),
        )
        .withColumn(
            "age_band",
            F.when(F.col("patient_age_at_encounter").isNull(), "UNKNOWN")
            .when(F.col("patient_age_at_encounter") < 18, "0-17")
            .when(F.col("patient_age_at_encounter") < 35, "18-34")
            .when(F.col("patient_age_at_encounter") < 50, "35-49")
            .when(F.col("patient_age_at_encounter") < 65, "50-64")
            .otherwise("65+"),
        )
    )
    _save_table(encounter_fact, table("gold_encounter_fact"), "overwrite")

    utilization = encounter_fact.groupBy(
        "encounter_date", "provider_specialty", "department", "encounter_type"
    ).agg(
        F.countDistinct("encounter_id").alias("encounter_count"),
        F.countDistinct("patient_token").alias("unique_patient_count"),
        F.sum("total_charge").alias("total_charges"),
    )
    _save_table(utilization, table("gold_utilization_daily"), "overwrite")

    claim_input = spark.table(table("silver_claims")).alias("c")
    claim_encounters = spark.table(table("silver_encounters")).alias("e")
    claim_patients = spark.table(table("silver_patients")).alias("p")
    claim_fact = (
        claim_input.join(
            claim_encounters,
            F.col("c.encounter_id") == F.col("e.encounter_id"),
            "left",
        )
        .join(claim_patients, F.col("e.patient_id") == F.col("p.patient_id"), "left")
        .select(
            F.col("c.claim_id"),
            F.col("c.encounter_id"),
            _patient_token_expression("e.patient_id", salt).alias("patient_token"),
            F.col("e.encounter_date"),
            F.year("e.encounter_date").alias("encounter_year"),
            F.month("e.encounter_date").alias("encounter_month"),
            F.col("c.claim_date"),
            F.col("c.payer"),
            F.col("c.claim_status"),
            F.col("c.billed_amount"),
            F.col("c.paid_amount"),
        )
    )
    _save_table(claim_fact, table("gold_claims_fact"), "overwrite")

    payer_metrics = claim_fact.groupBy("payer").agg(
        F.countDistinct("claim_id").alias("claim_count"),
        F.sum("billed_amount").alias("billed_amount"),
        F.sum("paid_amount").alias("paid_amount"),
        F.sum(F.when(F.col("claim_status") == "DENIED", 1).otherwise(0)).alias("denied_claim_count"),
    )
    payer_metrics = payer_metrics.withColumn(
        "reimbursement_rate",
        F.when(F.col("billed_amount") > 0, F.col("paid_amount") / F.col("billed_amount")),
    ).withColumn(
        "denial_rate",
        F.when(F.col("claim_count") > 0, F.col("denied_claim_count") / F.col("claim_count")),
    )
    _save_table(payer_metrics, table("gold_claims_by_payer"), "overwrite")

    monthly_utilization = encounter_fact.groupBy(
        "encounter_year", "encounter_month", "department", "provider_specialty"
    ).agg(
        F.countDistinct("encounter_id").alias("encounter_count"),
        F.countDistinct("patient_token").alias("unique_patient_count"),
        F.sum("total_charge").alias("total_charges"),
    )
    _save_table(monthly_utilization, table("platinum_monthly_utilization"), "overwrite")

    monthly_revenue = claim_fact.groupBy(
        "encounter_year", "encounter_month", "payer"
    ).agg(
        F.countDistinct("claim_id").alias("claim_count"),
        F.sum("billed_amount").alias("billed_amount"),
        F.sum("paid_amount").alias("paid_amount"),
        F.sum(F.when(F.col("claim_status") == "DENIED", 1).otherwise(0)).alias("denied_claim_count"),
    )
    monthly_revenue = monthly_revenue.withColumn(
        "denial_rate",
        F.when(
            F.col("claim_count") > 0,
            F.col("denied_claim_count") / F.col("claim_count"),
        ),
    ).withColumn(
        "reimbursement_rate",
        F.when(F.col("billed_amount") > 0, F.col("paid_amount") / F.col("billed_amount")),
    )
    _save_table(monthly_revenue, table("platinum_revenue_cycle"), "overwrite")


def _run(config: dict[str, Any]) -> None:
    from pyspark.dbutils import DBUtils
    from pyspark.sql import functions as F
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    dbutils = DBUtils(spark)
    catalog, schema = config["catalog"], config["schema"]
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`")

    batch_id = f"{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:8]}"
    valid_counts: dict[str, int] = {}
    quarantine_counts: dict[str, int] = {}

    for source in config["sources"]:
        dataframe = _read_source(spark, source, dbutils)
        columns = dataframe.columns
        dataframe = (
            dataframe.withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source_name", F.lit(source["source_name"]))
            .withColumn("_batch_id", F.lit(batch_id))
            .withColumn(
                "_record_hash",
                F.sha2(F.to_json(F.struct(*[F.col(f"`{name}`") for name in columns])), 256),
            )
        )
        _save_table(dataframe, _table_name(catalog, schema, f"bronze_{source['entity']}"), "append")

    for entity in sorted(ENTITIES):
        silver, quarantine = _silver_entity(spark, config, entity)
        silver_name = _table_name(catalog, schema, f"silver_{entity}")
        quarantine_name = _table_name(catalog, schema, f"silver_quarantine_{entity}")
        valid_counts[entity] = silver.count()
        quarantine_counts[entity] = quarantine.count()
        _save_table(silver, silver_name, "overwrite")
        _save_table(quarantine, quarantine_name, "overwrite")

    if config.get("token_salt_secret"):
        salt = _resolve_secret(config["token_salt_secret"], dbutils)
    else:
        salt = config["demo_token_salt"]
    if not salt:
        raise ValueError("Patient token salt resolved to an empty value")

    _build_analytics(spark, config, salt)

    quality = [
        (entity, valid_counts[entity], quarantine_counts[entity], batch_id)
        for entity in sorted(ENTITIES)
    ]
    quality_df = spark.createDataFrame(
        quality,
        ["entity", "valid_record_count", "quarantined_record_count", "pipeline_batch_id"],
    ).withColumn("reported_at", F.current_timestamp())
    _save_table(
        quality_df,
        _table_name(catalog, schema, "platinum_data_quality"),
        "overwrite",
    )
    print(
        "Pipeline completed. "
        f"Batch={batch_id}; valid={valid_counts}; quarantined={quarantine_counts}"
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, help="Path to the pipeline JSON configuration")
    parser.add_argument("--catalog", help="Override the config catalog (used by the bundle)")
    parser.add_argument("--schema", help="Override the config schema (used by the bundle)")
    parser.add_argument(
        "--validate-only",
        action="store_true",
        help="Validate configuration without importing or starting Spark",
    )
    args = parser.parse_args()

    try:
        config = _load_config(args.config, args.catalog, args.schema)
        if args.validate_only:
            print(f"Configuration valid: {Path(args.config)}")
            return 0
        _run(config)
        return 0
    except Exception as error:
        print(f"Pipeline failed: {error}", file=sys.stderr)
        raise


if __name__ == "__main__":
    raise SystemExit(main())
