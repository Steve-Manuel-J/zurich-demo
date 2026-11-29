# Profiling Report

**Profiled:** 2026-11-27  
**DBT Object:** bronze.zh_customer (Unity Catalog; no dbt project)  
**Source table:** zurich_demo.bronze.zh_customer

## Summary

| Metric | Value |
|------------|-----------------|
| **Column Count** | 31 |
| **Record Count** | 1,000 |
| **Unique Records** | 1,000 |
| **Duplicate Records** | 0 |

### Column Names and Data Types

<details>
<summary>Click to Expand</summary>

| Column Name | Data Type |
|---|---|
| ZH_CUST_ID | string |
| RECORD_TYPE | string |
| CUST_ROLE | string |
| LEGAL_NAME | string |
| TRADING_NAME | string |
| FIRST_NAME | string |
| LAST_NAME | string |
| JOB_TITLE | string |
| EMPLOYER_ZH_ID | string |
| PARENT_ZH_ID | string |
| GROUP_NAME | string |
| COMPANY_REG_NO | string |
| FCA_FRN | string |
| SIC_CODE | string |
| SEGMENT | string |
| ADDR_LINE1 | string |
| TOWN | string |
| POSTCODE | string |
| COUNTRY | string |
| EMAIL | string |
| PHONE | string |
| GW_ACCOUNT_NO | string |
| GW_PRODUCER_CODE | string |
| FIRST_CLIENT_ID | string |
| SAP_BP_ID | string |
| STATUS | string |
| SOURCE_OF_RECORD | string |
| CREATED_TS | timestamp_ntz |
| LAST_UPD_TS | timestamp_ntz |
| _ingested_at | timestamp |
| _source_file | string |

</details>

## Feed Type
**Snapshot (assumed; the tests cannot decide).** Batch identifier `_source_file` (confirmed by the user). Test 1 (file growth): 1 batch with 1,000 records, so no growth pattern can be observed. Test 2 (record overlap, key `ZH_CUST_ID`): 1,000 keys (100.00%) appear in 1 of 1 batches. Test 3 (distinct keys per batch): 1,000 distinct keys, 1,000 records, 1.00 records per key. One record per key per batch fits every feed type except Incremental Sets and CDC; there are no operation indicator columns, so CDC is excluded. Snapshot is assumed because the source is a full Excel extract; re-run Tests 1 to 3 when a second batch lands.

## Technical Fields

| Technical Column | Column Name |
|---|---|
| File Name | `_source_file` |
| Load Timestamp | `_ingested_at` |
| Extraction Timestamp | Not Found |
| Last Updated | `LAST_UPD_TS` |
| Batch Identifier | `_source_file` |

File Multi-Load Examples: none. 1 file, 1 load timestamp; no file has more than one load timestamp (extraction timestamp not available).

| Technical Column | Candidate Column Name | Comment | 3 examples |
|---|---|---|---|
| File Name | `_source_file` | Volume path with landing-date folder and sheet suffix; one value in this table. Accepted. | `/Volumes/zurich_demo/bronze/landing/2026-11-26/Zurich_Demo_Raw_Data.xlsx#ZH_CUSTOMER` (only value) |
| Load Timestamp | `_ingested_at` | Audit load time, one value for the whole table. Accepted. | `2026-11-26 14:45:49.563874` (only value) |
| Last Updated | `LAST_UPD_TS` | Source change time, 1,000 distinct values, 0 nulls, never before create time. Accepted. | `2026-11-17 14:28:23`; `2026-11-16 12:02:00`; `2026-11-15 17:07:26` |
| Load Timestamp | `CREATED_TS` | Source record creation time, not a batch load time. Rejected. | `2024-06-25 16:15:28`; `2026-10-20 15:55:00`; `2025-05-23 14:24:02` |
| Batch Identifier | `_source_file` | File name versioned by landing-date folder (2026-11-26); confirmed by the user. Accepted. | `/Volumes/zurich_demo/bronze/landing/2026-11-26/Zurich_Demo_Raw_Data.xlsx#ZH_CUSTOMER` (only value) |

* No extraction timestamp exists, so the applied date comes from the date in the file path (2026-11-26).
* `_ingested_at` differs between the four Bronze tables by a few seconds, so it would not identify one batch across tables; `_source_file` (date folder) is consistent.

## Unique Key Detection

**Unique Key**: ZH_CUST_ID

| Candidate | Record Count | Unique Records | Null_Records | Uniqueness % | Null % |
|---|---|---|---|---|---|
| ZH_CUST_ID | 1,000 | 1,000 | 0 | 100.00 | 0.00 |
| GW_ACCOUNT_NO | 1,000 | 254 | 1 | 25.40 | 0.10 |
| SAP_BP_ID | 1,000 | 356 | 1 | 35.60 | 0.10 |
| FIRST_CLIENT_ID | 1,000 | 260 | 1 | 26.00 | 0.10 |
| ZH_CUST_ID + _source_file | 1,000 | 1,000 | 0 | 100.00 | 0.00 |

* `GW_ACCOUNT_NO`, `SAP_BP_ID` and `FIRST_CLIENT_ID` are not keys. The script counts null groups, not null rows (null_records = 1): actual null rows are 736 (73.6%), 639 (63.9%) and 727 (72.7%). Non-null rows vs distinct values: GW_ACCOUNT_NO 264 vs 253, SAP_BP_ID 361 vs 355, FIRST_CLIENT_ID 273 vs 259, so some alternative ids are shared by several ZH records.
* With one batch, `ZH_CUST_ID` and `ZH_CUST_ID + _source_file` give the same result; once more batches land, `_source_file` becomes part of the key.
