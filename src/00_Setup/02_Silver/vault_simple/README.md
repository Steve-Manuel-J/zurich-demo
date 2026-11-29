# Simple Data Vault (Level 1) – Zurich Party Demo

A small Data Vault 2.0 layer in Silver, built side by side with the existing pipeline. It keeps every customer and policy key once, records how they relate, and keeps the full history of their details. Bronze, Silver and Gold are not changed.

* **Catalog / schema:** `zurich_demo.silver_vault` (the catalog comes from `00_Setup_Config`)
* **Sources:** `bronze.zh_customer` (Z Horizon), `bronze.gw_policy` (Guidewire PolicyCenter)
* **Standards:** the `data-vault` skill (EDM DV2.0 standards). Level 1 is a simplified version; see "Left out on purpose".
* **Status:** built and tested on 2026-11-28; runs daily in the job `Zurich_Party_Demo_Run_All`

## 1. The idea in one minute

| Table type | Holds | Example (Marvridge Dining Limited) |
| --- | --- | --- |
| Hub | Business keys only, each once | `ZH10000039` (Z Horizon), `C000534673` (Guidewire account) |
| Link | Which keys belong together | Z Horizon customer = Guidewire account; policy period belongs to account |
| Satellite | Descriptive details, with history | Name, postcode, segment, premium, status |

When a detail changes, the satellite gets one new row. Hubs and links stay the same, and old values are kept.

## 2. Files in this folder

| File | Type | Runs? | Purpose |
| --- | --- | --- | --- |
| `README.md` | Document | No | This file |
| `vault_simple.yml` | Design | No | Approved design: tables, keys, column mapping. No row counts. Documentation only; the notebooks do not read it. |
| `01_Vault_Create` | Notebook | Yes | Creates the schema, 2 stage views, 6 tables and 2 history views. Safe to re-run. |
| `02_Vault_Load` | Notebook | Yes | Loads hubs, then links, then satellites. Insert-only; safe to re-run. Also defines helper functions for 03 and 04. |
| `03_Vault_Tests` | Notebook | Yes | Runs 8 tests (46 checks); expected values are calculated from Bronze. Fails the run if any check fails. |
| `04_Vault_Demo` | Notebook | Manual | Team walkthrough using Marvridge. Read-only. |

## 3. End-to-end flow

```
bronze.zh_customer ─┐
                    ├─► stage views (stg_zh_customer, stg_gw_policy)
bronze.gw_policy  ──┘        clean keys + fingerprints (hash keys, hashdiffs)
                                   │
                ┌──────────────────┼──────────────────┐
                ▼                  ▼                  ▼
              HUBS               LINKS            SATELLITES (_v0 history tables)
        hub_party_source   lnk_zh_gw_account    sat_zh_customer_v0
        hub_policy_period  lnk_policy_period    sat_gw_policy_period_v0
                                                      │
                                                      ▼
                                       _v1 views (DV_END_DATE, IS_CURRENT)
```

Execution order in the job (`00_Run_All` step list):

| Step | Notebook |
| --- | --- |
| 1–4 | Setup, Bronze, Silver (existing) |
| **5** | `vault_simple/01_Vault_Create` |
| **6** | `vault_simple/02_Vault_Load` |
| **7** | `vault_simple/03_Vault_Tests` |
| 8–11 | Gold, Validation (existing) |

## 4. Objects in `silver_vault`

| Object | Type | Built from |
| --- | --- | --- |
| `stg_zh_customer` | Stage view | `bronze.zh_customer` |
| `stg_gw_policy` | Stage view | `bronze.gw_policy` |
| `hub_party_source` | Hub | Z Horizon IDs (`ZH`) and Guidewire accounts (`GW_ACCOUNT`) |
| `hub_policy_period` | Hub | `PolicyPeriodID` |
| `lnk_zh_gw_account` | Link | `ZH_CUST_ID` and `GW_ACCOUNT_NO` |
| `lnk_policy_period` | Link | `PolicyPeriodID` and `AccountNumber` |
| `sat_zh_customer_v0` / `_v1` | Satellite table / view | 26 Z Horizon detail columns |
| `sat_gw_policy_period_v0` / `_v1` | Satellite table / view | 27 policy and account detail columns |

Row counts are not recorded here because they change when new Bronze files arrive. `03_Vault_Tests` calculates the expected rows from Bronze on every run (see section 7).

Account details are kept in `sat_gw_policy_period`, not in a separate account satellite, because some accounts have different details on different policy rows (variation check, 2026-11-28).

## 5. How keys and fingerprints are made

| Item | Rule | Example |
| --- | --- | --- |
| Clean key | `upper(trim(regexp_replace(key, '\\s+', ' ')))` | ` zh10000039 ` → `ZH10000039` |
| Hub hash key | `md5('ZUK' \|\| source code \|\| clean key)` | `ZUK\|\|ZH\|\|ZH10000039` → `2c8678e9…` |
| Link hash key | `md5('ZUK' \|\| code 1 \|\| key 1 \|\| code 2 \|\| key 2)` | `…ZH10000039\|\|GW_ACCOUNT\|\|C000534673` → `9dc58d50…` |
| Hashdiff | `md5` of all detail columns in a fixed order, NULL → `^^` | Changes when any detail changes |

Metadata on every row: `DV_TENANT_CODE` (`ZUK`), `DV_LOAD_TIMESTAMP` (Bronze `_ingested_at`), `DV_APPLIED_DATE` (date in the file path), `DV_RECORD_SOURCE` (Bronze `_source_file`).

## 6. How loading works

* **Hubs and links:** `MERGE ... WHEN NOT MATCHED THEN INSERT` on the hash key. A key is added once and never updated.
* **Satellites:** a row is inserted only when its hashdiff differs from the latest stored row for that key. `DV_SUBSEQUENCE` orders several rows for one key in one load.
* **Re-runs:** running the load again on the same Bronze data adds 0 rows.

## 7. Tests (`03_Vault_Tests`)

| # | Test | Pass if |
| --- | --- | --- |
| 1 | Row counts | Hubs and links = distinct cleaned keys in Bronze; satellites have one current row per Bronze key. Calculated from Bronze on every run. |
| 2 | Unique keys | No duplicate hash keys in hubs or links |
| 3 | Links point to real hubs | Every link key exists in its hub |
| 4 | Satellites point to real hubs | Every satellite key exists in its hub; no duplicate versions |
| 5 | Nothing lost | Every Bronze key and relationship is in the vault |
| 6 | Re-run safe | A second load adds 0 rows |
| 7 | History works | A simulated change adds exactly 1 satellite row; stored hashdiffs match the design column lists |
| 8 | Matches the source | Current vault values equal Bronze, row for row |

Expected values are never typed in: they are calculated from Bronze on every run, so the tests keep working as data grows.

Latest result (2026-11-28): all 8 tests (46 checks) PASS. Job run 587692810621715 succeeded with the vault steps, and the existing post-load checks are still 8/8 PASS.

## 8. How to run

* **Automatically:** the job `Zurich_Party_Demo_Run_All` runs steps 5–7 on every run.
* **By hand:** run `01_Vault_Create`, then `02_Vault_Load`, then `03_Vault_Tests`, on serverless compute.
* **Demo:** open `04_Vault_Demo` and run all cells. It writes nothing.

## 9. Dependencies

* `00_Run_All/00_Setup_Config`, referenced by relative path `../../00_Run_All/00_Setup_Config`
* Bronze tables `zh_customer` and `gw_policy`
* `03_Vault_Tests` and `04_Vault_Demo` use `./02_Vault_Load`
* Notebooks are found by folder path, not by ID. Moving this folder breaks the step paths in `00_Run_All`.
* **Design changes must be made in two places:** `vault_simple.yml`, plus the code in `01_Vault_Create` (stage views and tables) and `02_Vault_Load` (`ZH_PAYLOAD`, `GW_PAYLOAD`).

## 10. Left out on purpose (planned for later levels)

* Effectivity tables on links and delete tracking on hubs
* Ghost rows for missing keys (none are missing in these two tables)
* Separate tables for personal data (names, email and phone stay in `sat_zh_customer`)
* Claims, billing, producers, parent/employer and FIRST/SAP links
* Business Vault (party matching, best attributes) and point-in-time tables
* Test results are shown in the notebook, not saved to `quarantine.post_load_checks`

## 11. Known points

* Hub keys are stored in uppercase (`pc:7106113` becomes `PC:7106113`). Level 2 must return the original value to v2.

## 12. Next: Level 2 (move v2 onto the vault)

Rewire the v2 views in `zurich_demo.pipeline_source` one at a time: `zh_customer` first, then `gw_policy`. For each view: back up the definition, build a copy that reads from the vault, compare it with the original (0 differences both ways), swap, then re-run v2 and compare its results. Needs team agreement, the view owner (Sherin) to run the swap, and read access to `zurich_party_gold` and `zurich_party_mart`.

## 13. Change log

| Date | Change | By |
| --- | --- | --- |
| 2026-11-28 | Level 1 designed, built, tested and added to `00_Run_All` | Swetha K |
| 2026-11-28 | Tests calculate expected rows from Bronze; all fixed row counts removed from the YAML, README and notebooks | Swetha K |
