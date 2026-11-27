# Databricks notebook source
# DBTITLE 1,Zurich Party Demo - Setup and Config
# MAGIC %md
# MAGIC # Zurich Party Demo: Setup and Config
# MAGIC
# MAGIC Creates the Unity Catalog objects for the Zurich UK Commercial Insurance Party demo (bronze, silver, gold, quarantine schemas and the landing volume) and defines the shared settings used by every other notebook. Safe to re-run: every step is `IF NOT EXISTS`.
# MAGIC
# MAGIC **Run order:** `00_Setup_Config` → `01_Bronze` → `02_Silver` → `03_Gold` → `04_Validation` (or run everything from `00_Run_All`).
# MAGIC
# MAGIC Other notebooks load these settings with `%run ../00_Run_All/00_Setup_Config`.

# COMMAND ----------

# DBTITLE 1,Shared settings
# Shared settings for the Zurich Party demo. Change values here only.
dbutils.widgets.text("catalog", "zurich_demo")
CATALOG = dbutils.widgets.get("catalog")

SCHEMAS = {
    "bronze":     "Bronze: source tables landed as-is from Guidewire (PolicyCenter, BillingCenter, ClaimCenter) and Z Horizon. Nothing fixed here.",
    "silver":     "Silver: the Party resolved - party_xref (match and merge), BA review queue, organisation and contact.",
    "gold":       "Gold: star schema - fact_policy_period and dim_party (used as customer, broker and payer).",
    "quarantine": "Quarantine: records that fail a join or rule, checked after every load (e.g. claim_no_term).",
}

BRONZE, SILVER, GOLD, QUARANTINE = (f"{CATALOG}.{s}" for s in ["bronze", "silver", "gold", "quarantine"])

# Landing volume for raw source files
VOLUME = f"{BRONZE}.landing"
LANDING_PATH = f"/Volumes/{CATALOG}/bronze/landing"
SOURCE_FILE = f"{LANDING_PATH}/2026-11-26/Zurich_Demo_Raw_Data.xlsx"

# Source tables: bronze table name -> (source system, sheet range in the source file)
SOURCE_TABLES = {
    "gw_policy":   ("Guidewire PolicyCenter",  "GW_POLICY!A1:AD1001"),
    "gw_billing":  ("Guidewire BillingCenter", "GW_BILLING!A1:U1001"),
    "gw_claim":    ("Guidewire ClaimCenter",   "GW_CLAIM!A1:Y1001"),
    "zh_customer": ("Z Horizon",               "ZH_CUSTOMER!A1:AC1001"),
}

# Business settings from the build guide
AS_OF_DATE = "2026-11-20"       # as-of date for in-force, earned premium and overdue (use current_date() for live data)
LARGE_LOSS_THRESHOLD = 100000   # GBP net incurred
DIRECT_PRODUCER_CODE = "PRD-0001"  # direct business: no broker

# Match confidence per rule -> silver.party_xref.match_confidence / confidence_basis. The business can change these.
MATCH_CONFIDENCE = {
    "R1":       (0.99, "company number"),
    "R2":       (0.97, "GW account in Z Horizon"),
    "R3":       (0.95, "FIRST/SAP ID"),
    "R4":       (0.90, "name + postcode"),
    "R7":       (0.85, "payer = insured"),
    "R8":       (0.95, "producer code"),
    "R9":       (0.85, "producer name without office"),
    "R10":      (0.80, "contact name + employer/phone/email"),
    "NO MATCH": (1.00, "no match"),      # singleton: the record is its own party
    "BA":       (0.90, "BA accepted"),   # link made from an accepted BA review suggestion
}

# BA review queue scoring -> silver.ba_review_queue.match_confidence / confidence_band
BA_SCORE_WEIGHTS = {"name": 0.5, "postcode": 0.3, "company_no": 0.2}
BA_CONFIDENCE_BANDS = {"HIGH": 0.85, "MEDIUM": 0.65}  # >= 0.85 HIGH, >= 0.65 MEDIUM, else LOW

# AI suggestion for the BA queue (advice only; never sets ba_decision)
AI_MODEL = "system.ai.claude-sonnet-4-6"

print(f"Catalog: {CATALOG} | As-of date: {AS_OF_DATE} | Source file: {SOURCE_FILE}")

# COMMAND ----------

# DBTITLE 1,Check the catalog exists
# The catalog must be created from Catalog Explorer (this workspace uses Default Storage,
# so CREATE CATALOG in SQL fails without a storage location).
if not spark.sql(f"SHOW CATALOGS LIKE '{CATALOG}'").count():
    raise Exception(f"Catalog '{CATALOG}' not found. Create it in Catalog Explorer, then re-run this notebook.")
spark.sql(f"USE CATALOG {CATALOG}")
print(f"Catalog '{CATALOG}' found")

# COMMAND ----------

# DBTITLE 1,Create schemas
for schema, comment in SCHEMAS.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}")
    spark.sql(f"COMMENT ON SCHEMA {CATALOG}.{schema} IS '{comment}'")
    print(f"Schema ready: {CATALOG}.{schema}")

# COMMAND ----------

# DBTITLE 1,Create landing volume
spark.sql(f"CREATE VOLUME IF NOT EXISTS {VOLUME} COMMENT 'Raw source files as received'")
print(f"Volume ready: {VOLUME}  ({LANDING_PATH})")

# Confirm the source file is in place for 01_Bronze
try:
    dbutils.fs.ls(SOURCE_FILE)
    print(f"Source file found: {SOURCE_FILE}")
except Exception:
    print(f"WARNING: source file not found at {SOURCE_FILE}. Upload it to the landing volume before running 01_Bronze.")

# COMMAND ----------

# DBTITLE 1,SQL session variables for business settings
# Make the business settings available to %sql cells in any notebook that %runs this one.
spark.sql(f"DECLARE OR REPLACE VARIABLE as_of_date DATE DEFAULT DATE'{AS_OF_DATE}'")
spark.sql(f"DECLARE OR REPLACE VARIABLE large_loss_threshold DECIMAL(18,2) DEFAULT {int(LARGE_LOSS_THRESHOLD)}")
spark.sql(f"DECLARE OR REPLACE VARIABLE direct_producer_code STRING DEFAULT '{DIRECT_PRODUCER_CODE}'")
print(spark.sql("SELECT as_of_date, large_loss_threshold, direct_producer_code").first())

# COMMAND ----------

# DBTITLE 1,Setup summary
display(spark.sql(f"""
  SELECT schema_name, comment
  FROM {CATALOG}.information_schema.schemata
  WHERE schema_name IN ({', '.join(repr(s) for s in SCHEMAS)})
  ORDER BY schema_name
"""))