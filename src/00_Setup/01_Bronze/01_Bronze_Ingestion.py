# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Bronze Ingestion
# MAGIC %md
# MAGIC # Bronze Ingestion: Guidewire and Z Horizon
# MAGIC
# MAGIC Lands the four source tables in `zurich_demo.bronze` exactly as received: source column names kept, every ID as STRING, audit columns `_ingested_at` and `_source_file` added, append-only. **Nothing is fixed here**: duplicates, typos and blanks stay so Silver can resolve them.
# MAGIC
# MAGIC | Bronze table | Source system | Grain |
# MAGIC | --- | --- | --- |
# MAGIC | `gw_policy` | Guidewire PolicyCenter | One row per policy period |
# MAGIC | `gw_billing` | Guidewire BillingCenter | One row per invoice / instalment |
# MAGIC | `gw_claim` | Guidewire ClaimCenter | One row per claim |
# MAGIC | `zh_customer` | Z Horizon | One row per customer master record (organisations and people) |
# MAGIC
# MAGIC Re-running is safe: a source file that is already loaded is skipped, so rows are never duplicated.

# COMMAND ----------

# DBTITLE 1,Load shared settings
# MAGIC %run ../00_Run_All/00_Setup_Config

# COMMAND ----------

# DBTITLE 1,Source column types
from pyspark.sql import functions as F

# Type rules for the landed columns. IDs and codes stay STRING; only these columns are typed.
DATE_COLS = {
    "gw_policy":   ["PeriodStart", "PeriodEnd", "CancellationDate"],
    "gw_billing":  ["InvoiceDate", "DueDate", "PaidDate"],
    "gw_claim":    ["PolicyEffectiveDate", "LossDate", "ReportedDate", "ClosedDate"],
    "zh_customer": [],
}
MONEY_COLS = {  # GBP amounts, 2 decimal places
    "gw_policy":   ["TotalPremium"],
    "gw_billing":  ["InvoiceAmount", "AmountPaid"],
    "gw_claim":    ["TotalPaid", "OutstandingReserve", "RecoveryAmount"],
    "zh_customer": [],
}
OTHER_TYPES = {"TermNumber": "int", "InstallmentNumber": "int", "TotalSumInsured": "bigint", "CommissionPct": "decimal(5,2)"}

TABLE_COMMENTS = {
    "gw_policy":   "Guidewire PolicyCenter policy periods (one row per policy term/transaction).",
    "gw_billing":  "Guidewire BillingCenter invoices (one row per invoice/instalment).",
    "gw_claim":    "Guidewire ClaimCenter claims (one row per claim).",
    "zh_customer": "Z Horizon customer master: organisations and people (customers, prospects, brokers, contacts) in one table.",
}

# COMMAND ----------

# DBTITLE 1,Ingestion function
def ingest(table, source_system, sheet_range):
    """Land one source table in bronze as-is. Skips the load if this source file is already in the table."""
    target = f"{BRONZE}.{table}"
    source_ref = f"{SOURCE_FILE}#{sheet_range.split('!')[0]}"

    if spark.catalog.tableExists(target) and spark.table(target).filter(F.col("_source_file") == source_ref).limit(1).count():
        return (table, source_system, "SKIPPED (already loaded)", 0)

    raw = spark.sql(f"""
        SELECT * FROM read_files('{SOURCE_FILE}', format => 'excel', headerRows => 1,
                                 dataAddress => '{sheet_range}', schemaEvolutionMode => 'none')""")

    cols = []
    for f in raw.schema.fields:
        c = f.name
        if c in DATE_COLS[table]:    cols.append(F.to_date(c).alias(c))
        elif c in MONEY_COLS[table]: cols.append(F.round(c, 2).cast("decimal(18,2)").alias(c))
        elif c in OTHER_TYPES:       cols.append(F.col(c).cast(OTHER_TYPES[c]).alias(c))
        else:                        cols.append(F.col(c))
    out = raw.select(*cols, F.current_timestamp().alias("_ingested_at"), F.lit(source_ref).alias("_source_file"))

    # Guard: typing must not blank out any value
    before = raw.agg(*[F.count(c).alias(c) for c in raw.columns]).first().asDict()
    after  = out.agg(*[F.count(c).alias(c) for c in raw.columns]).first().asDict()
    lost = {c: (before[c], after[c]) for c in before if before[c] != after[c]}
    if lost:
        raise ValueError(f"{table}: values lost during typing {lost}")

    out.write.mode("append").saveAsTable(target)
    spark.sql(f"COMMENT ON TABLE {target} IS '{TABLE_COMMENTS[table]} Bronze: landed as-is from {source_system}; synthetic data; no cleansing applied. Append-only.'")
    spark.sql(f"ALTER TABLE {target} ALTER COLUMN _ingested_at COMMENT 'Load timestamp (audit)'")
    spark.sql(f"ALTER TABLE {target} ALTER COLUMN _source_file COMMENT 'Source of the record (audit)'")
    return (table, source_system, "LOADED", raw.count())

# COMMAND ----------

# DBTITLE 1,Run ingestion for all source tables
# Ingest all source tables
results = [ingest(t, sys, rng) for t, (sys, rng) in SOURCE_TABLES.items()]
display(spark.createDataFrame(results, "table string, source_system string, status string, rows_loaded long"))

# COMMAND ----------

# DBTITLE 1,Bronze row counts
display(spark.sql(" UNION ALL ".join(
    f"SELECT '{t}' AS table_name, COUNT(*) AS total_rows, COUNT(DISTINCT _source_file) AS source_files, MAX(_ingested_at) AS last_ingested_at FROM {BRONZE}.{t}"
    for t in SOURCE_TABLES)))