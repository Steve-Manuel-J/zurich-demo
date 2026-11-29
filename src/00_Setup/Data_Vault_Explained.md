# Data Vault

This page explains the Data Vault built in `zurich_demo.silver_vault`: how data flows into it, what each table is for, and how it is created. It is built **side by side** with the existing Silver and Gold, which stay unchanged.

---

## 1. The flow

Data moves in one direction, from left to right:

```
Source files  -->  Bronze  -->  Stage views  -->  Hubs / Links / Satellites  -->  V1 views  -->  (later) Business Vault  -->  (later) Gold
```

In detail:

```
Z Horizon customer file --> bronze.zh_customer --> stg_zh_customer --+--> hub_party_source (ZH customer IDs)
                                                                    +--> lnk_zh_gw_account
                                                                    +--> sat_zh_customer_v0 --> sat_zh_customer_v1

Guidewire policy file   --> bronze.gw_policy   --> stg_gw_policy   --+--> hub_party_source (GW account numbers)
                                                                    +--> hub_policy_period
                                                                    +--> lnk_policy_period
                                                                    +--> sat_gw_policy_period_v0 --> sat_gw_policy_period_v1
```

* `hub_party_source` is the meeting point: customer IDs from Z Horizon and account numbers from Guidewire sit in the same list.
* `lnk_zh_gw_account` connects the two systems (customer = account).
* `lnk_policy_period` connects an account to its policy periods.
* Today the flow ends at the V1 views (used by tests and demo queries). Nothing in Gold reads from the vault yet.

---

## 2. The idea in one picture

Think of the vault as a filing cabinet with three kinds of drawers instead of one big messy folder:

| Drawer | Name prefix | What it holds | Everyday comparison |
| --- | --- | --- | --- |
| Hub | `hub_` | Only the ID of each thing, once | A register of who exists |
| Link | `lnk_` | Which IDs are connected | "Customer A owns Account B" |
| Satellite | `sat_` | All the details, with history | A details file where a new page is added when something changes; old pages are kept |

Two helper types:

| Helper | Name pattern | What it does |
| --- | --- | --- |
| Stage view | `stg_` | Tidies the raw Bronze data (cleans IDs, builds keys) before it is filed. Stores nothing |
| V1 view | `_v1` | Shows a satellite with an end date and an "is this the latest?" flag. Stores nothing |

---

## 3. Step by step

| Step | Object | Where it reads from | Where it writes to | Purpose | Key columns used to map the flow |
| --- | --- | --- | --- | --- | --- |
| 1. Source files | Z Horizon customer file, Guidewire policy file | Source systems | Bronze | Raw extracts from the two systems | Customer file: `ZH_CUST_ID`, `GW_ACCOUNT_NO`. Policy file: `PolicyPeriodID`, `AccountNumber` |
| 2. Bronze | `bronze.zh_customer`, `bronze.gw_policy` | Source files | Stage views | Keeps the files exactly as they arrived, plus `_ingested_at` and `_source_file`. Never changed by the vault | Same IDs as the files, plus `_ingested_at` (load time) and `_source_file` (file name) |
| 3. Stage | `stg_zh_customer`, `stg_gw_policy` (views) | Bronze | Hubs, links, satellites | Cleans IDs once (trim, upper case) and builds the keys, so every table gets identical keys | `ZH_CUST_ID` → `zh_cust_id_bk` → `DV_HASHKEY__HUB_PARTY_SOURCE_ZH`; `GW_ACCOUNT_NO` / `AccountNumber` → `gw_account_bk` → `DV_HASHKEY__HUB_PARTY_SOURCE_GW_ACCOUNT`; `PolicyPeriodID` → `policy_period_bk` → `DV_HASHKEY__HUB_POLICY_PERIOD`; link keys `DV_HASHKEY__LNK_ZH_GW_ACCOUNT`, `DV_HASHKEY__LNK_POLICY_PERIOD`; fingerprints `DV_HASHDIFF__SAT_ZH_CUSTOMER`, `DV_HASHDIFF__SAT_GW_POLICY_PERIOD`; `_ingested_at` → `DV_LOAD_TIMESTAMP`, `_source_file` → `DV_RECORD_SOURCE` |
| 4. Hubs | `hub_party_source`, `hub_policy_period` | Stage views | Referred to by links and satellites | Master list of IDs: which customers, accounts and policy periods exist | `hub_party_source`: `DV_HASHKEY__HUB_PARTY_SOURCE` + `source_key` (the cleaned ID) + `DV_BKCC` (`ZH` or `GW_ACCOUNT`). `hub_policy_period`: `DV_HASHKEY__HUB_POLICY_PERIOD` + `policy_period_id` |
| 5. Links | `lnk_zh_gw_account`, `lnk_policy_period` | Stage views | Connect hubs to each other | Relationships exactly as the source states them | `lnk_zh_gw_account`: `DV_HASHKEY__HUB_PARTY_SOURCE_ZH` and `DV_HASHKEY__HUB_PARTY_SOURCE_GW_ACCOUNT` (both join to `hub_party_source.DV_HASHKEY__HUB_PARTY_SOURCE`). `lnk_policy_period`: `DV_HASHKEY__HUB_POLICY_PERIOD` (joins to `hub_policy_period`) and `DV_HASHKEY__HUB_PARTY_SOURCE_GW_ACCOUNT` (joins to `hub_party_source`) |
| 6. Satellites | `sat_zh_customer_v0`, `sat_gw_policy_period_v0` | Stage views | V1 views | The details, with full history. A new row only when something changes | `sat_zh_customer_v0`: `DV_HASHKEY__HUB_PARTY_SOURCE` (joins to the hub) + `DV_HASHDIFF__SAT_ZH_CUSTOMER`. `sat_gw_policy_period_v0`: `DV_HASHKEY__HUB_POLICY_PERIOD` (joins to the hub) + `DV_HASHDIFF__SAT_GW_POLICY_PERIOD`. Each version is identified by hash key + `DV_LOAD_TIMESTAMP` + `DV_SUBSEQUENCE` |
| 7. V1 views | `sat_zh_customer_v1`, `sat_gw_policy_period_v1` | Satellites (`_v0`) | Tests, demo queries; later Business Vault and Gold | Adds `DV_END_DATE` and `IS_CURRENT` so the latest version is easy to pick | Same hash keys as the `_v0` table, plus `DV_END_DATE` and `IS_CURRENT` (filter `IS_CURRENT = true` for the latest) |

How to read the key column: a source ID is cleaned in the stage view (`_bk` column), then turned into a hash key (`DV_HASHKEY__...`). The same ID always gives the same hash key, so hubs, links and satellites join on these `DV_HASHKEY__...` columns.

---

## 4. Each table in one line

| Table | Type | In plain words |
| --- | --- | --- |
| `stg_zh_customer` | View | Preparation step: tidies the raw customer data before it is filed |
| `stg_gw_policy` | View | Preparation step: tidies the raw policy data before it is filed |
| `hub_party_source` | Table | List of every customer ID (Z Horizon) and every account number (Guidewire). Column `DV_BKCC` says which system: `ZH` or `GW_ACCOUNT` |
| `hub_policy_period` | Table | List of every policy period ID |
| `lnk_zh_gw_account` | Table | Which Z Horizon customer is the same as which Guidewire account (as filled in by Z Horizon in `GW_ACCOUNT_NO`) |
| `lnk_policy_period` | Table | Which policy periods belong to which Guidewire account |
| `sat_zh_customer_v0` | Table | Customer details and how they changed over time |
| `sat_gw_policy_period_v0` | Table | Policy period (and account) details and how they changed over time |
| `sat_zh_customer_v1` | View | Same customer details plus "latest version" flag |
| `sat_gw_policy_period_v1` | View | Same policy details plus "latest version" flag |

---

## 5. A simple example

Customer John Smith has ID `ZH123` in Z Horizon and account `C999` in Guidewire, with two policies.

* `hub_party_source` stores just `ZH123` and `C999`.
* `lnk_zh_gw_account` stores "`ZH123` is the same as `C999`".
* `hub_policy_period` stores the two policy period IDs.
* `lnk_policy_period` stores "both policy periods belong to `C999`".
* `sat_zh_customer_v0` stores John's name and address. If he moves, a new row is added; the old address stays.
* `sat_gw_policy_period_v0` stores each policy's premium and dates.
* `sat_zh_customer_v1` shows the same rows and marks the newest address with `IS_CURRENT = true`.

---

## 6. Columns you will see everywhere

| Column | Meaning |
| --- | --- |
| `DV_HASHKEY__...` | A fixed 32-character code made from the ID. Same ID always gives the same code, so tables join on it |
| `DV_HASHDIFF__...` | A fingerprint of all detail columns. If it changes, a new satellite row is added |
| `DV_BKCC` | Which system the ID comes from (`ZH`, `GW_ACCOUNT`, `GW`) |
| `DV_TENANT_CODE` | Always `ZUK` (Zurich UK) |
| `DV_LOAD_TIMESTAMP` | When the row was loaded (Bronze `_ingested_at`) |
| `DV_APPLIED_DATE` | Date of the source extract (from the file path) |
| `DV_RECORD_SOURCE` | The source file the row came from |
| `DV_SUBSEQUENCE` | Order of rows if one ID has several rows in the same load |
| `DV_END_DATE`, `IS_CURRENT` | Only in V1 views: when a version ended, and whether it is the latest |

---

## 7. How it is created

It runs inside the job `Zurich_Party_Demo_Run_All` (notebook `00_Run_All`), after the existing Silver steps. Notebooks are in `00_Setup/02_Silver/vault_simple/`; the design is in `vault_simple.yml`.

| Order | Notebook | What it does |
| --- | --- | --- |
| 1 | `01_Vault_Create` | Creates the schema, tables, views and comments if missing |
| 2 | `02_Vault_Load` | Loads hubs first, then links, then satellites. Insert-only; re-running adds nothing new |
| 3 | `03_Vault_Tests` | Checks: no duplicate keys, every link/satellite points to an existing hub key, every Bronze ID is present, re-run adds nothing. The job fails if a test fails |
| - | `04_Vault_Demo` | Example read-only queries (not part of the job) |

Load rules:

* **Insert-only**: rows are never updated or deleted; changes arrive as new rows.
* **Safe to re-run**: the same Bronze data loaded twice adds nothing.
* **Fixed order**: hubs, then links, then satellites, so nothing points to a missing ID.

---

## 8. Why build it this way

* **Nothing is lost**: old values are kept as history.
* **Easy to extend**: a new system or relationship is a new table; existing tables are untouched.
* **Traceable**: every row says which file it came from and when.
* **No hidden rules**: the vault stores what each system says; business rules come in the next layer.

---

## 9. What comes next (not built yet)

1. **Business Vault**: match parties across systems (today done by `party_xref`), pick the best value per attribute, link claims and invoices to policy periods - all built from the vault.
2. **Gold test**: rebuild Gold from the vault in a test schema and compare row for row with current Gold.
3. **Switch**: only after approval, Gold reads from the vault instead of the current Silver.
