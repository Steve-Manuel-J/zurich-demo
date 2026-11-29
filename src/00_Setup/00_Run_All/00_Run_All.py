# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Run the whole Zurich Party demo build
# MAGIC %md
# MAGIC # Zurich Party Demo: Run All
# MAGIC
# MAGIC Runs every notebook in build order and stops at the first failure. Each step runs in its own context and loads `00_Setup_Config` itself. Safe to re-run: Bronze skips files already loaded, Silver and Gold rebuild their tables, and BA decisions made in `silver.ba_review_queue` are kept.
# MAGIC
# MAGIC | # | Layer | Notebook | Writes |
# MAGIC | --- | --- | --- | --- |
# MAGIC | 1 | Setup | `00_Setup_Config` | Schemas, landing volume |
# MAGIC | 2 | Bronze | `01_Bronze_Ingestion` | `bronze.gw_policy`, `gw_billing`, `gw_claim`, `zh_customer` |
# MAGIC | 3 | Silver | `01_Party_Matching` | `silver.party_xref`, `silver.ba_review_queue` |
# MAGIC | 4 | Silver | `02_Organisation_Contact` | `silver.organisation`, `silver.contact` |
# MAGIC | 5 | Vault | `vault_simple/01_Vault_Create` | `silver_vault` schema, tables and views (if not there) |
# MAGIC | 6 | Vault | `vault_simple/02_Vault_Load` | `silver_vault` hubs, links, satellites (insert-only) |
# MAGIC | 7 | Vault | `vault_simple/03_Vault_Tests` | Nothing (fails the run if any of the 8 vault tests fails) |
# MAGIC | 8 | Gold | `01_Quarantine_Claim_No_Term` | `quarantine.claim_no_term` |
# MAGIC | 9 | Gold | `02_Fact_Policy_Period` | `gold.fact_policy_period` |
# MAGIC | 10 | Gold | `03_Dim_Party` | `gold.dim_party` |
# MAGIC | 11 | Validation | `01_Post_Load_Checks` | `quarantine.post_load_checks` (fails the run if any check fails) |
# MAGIC
# MAGIC The Vault steps (simple Data Vault, Level 1) read Bronze only; they do not change Silver or Gold.
# MAGIC
# MAGIC This is the notebook to schedule as a Lakeflow Job.

# COMMAND ----------

# DBTITLE 1,Catalog parameter
# Catalog for every step; set as the job parameter `catalog` (default zurich_demo)
dbutils.widgets.text("catalog", "zurich_demo")
CATALOG = dbutils.widgets.get("catalog")
print(f"Catalog: {CATALOG}")

# COMMAND ----------

# DBTITLE 1,Build order
# Paths are relative to this notebook (00_Setup/00_Run_All/)
STEPS = [
    ("Setup",      "./00_Setup_Config"),
    ("Bronze",     "../01_Bronze/01_Bronze_Ingestion"),
    ("Silver",     "../02_Silver/01_Party_Matching"),
    ("Silver",     "../02_Silver/02_Organisation_Contact"),
    ("Vault",      "../02_Silver/vault_simple/01_Vault_Create"),
    ("Vault",      "../02_Silver/vault_simple/02_Vault_Load"),
    ("Vault",      "../02_Silver/vault_simple/03_Vault_Tests"),
    ("Gold",       "../03_Gold/01_Quarantine_Claim_No_Term"),
    ("Gold",       "../03_Gold/02_Fact_Policy_Period"),
    ("Gold",       "../03_Gold/03_Dim_Party"),
    ("Validation", "../04_Validation/01_Post_Load_Checks"),
]
STEP_TIMEOUT_SECONDS = 1800
print(f"{len(STEPS)} steps")

# COMMAND ----------

# DBTITLE 1,Run every step, stop at the first failure
import time
from datetime import datetime

run_log = []
for i, (layer, path) in enumerate(STEPS, start=1):
    name = path.rsplit("/", 1)[-1]
    started = time.time()
    print(f"[{datetime.now():%H:%M:%S}] {i}/{len(STEPS)} {layer}: {name} ...")
    try:
        dbutils.notebook.run(path, STEP_TIMEOUT_SECONDS, {"catalog": CATALOG})
        run_log.append((i, layer, name, "SUCCESS", round(time.time() - started, 1), None))
    except Exception as e:
        run_log.append((i, layer, name, "FAILED", round(time.time() - started, 1), str(e)[:500]))
        break

display(spark.createDataFrame(run_log, "step int, layer string, notebook string, status string, seconds double, error string"))

failed = [r for r in run_log if r[3] == "FAILED"]
if failed:
    raise Exception(f"Run stopped at step {failed[0][0]} ({failed[0][2]}): {failed[0][5]}")
print(f"All {len(run_log)} steps succeeded in {sum(r[4] for r in run_log):.0f}s")

# COMMAND ----------

# DBTITLE 1,Headline result and post-load checks
# Demo headline (guide H1: 279 companies in 202 groups) and the checks from this run
display(spark.sql(f"""
  SELECT COUNT(DISTINCT f.customer_party_key) AS active_uk_customers,
         COUNT(DISTINCT d.group_party_key)    AS corporate_groups
  FROM {CATALOG}.gold.fact_policy_period f
  JOIN {CATALOG}.gold.dim_party d ON d.party_key = f.customer_party_key
  WHERE f.is_in_force AND d.country_code = 'GB'"""))

display(spark.sql(f"""
  SELECT check, expected, actual, status, checked_at
  FROM {CATALOG}.quarantine.post_load_checks
  WHERE run_id = (SELECT max_by(run_id, checked_at) FROM {CATALOG}.quarantine.post_load_checks)"""))