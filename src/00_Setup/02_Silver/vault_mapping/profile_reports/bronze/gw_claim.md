# Profiling Report

**Profiled:** 2026-11-27  
**DBT Object:** bronze.gw_claim (Unity Catalog; no dbt project)  
**Source table:** zurich_demo.bronze.gw_claim

## Summary

| Metric | Value |
|------------|-----------------|
| **Column Count** | 27 |
| **Record Count** | 1,000 |
| **Unique Records** | 1,000 |
| **Duplicate Records** | 0 |

### Column Names and Data Types

<details>
<summary>Click to Expand</summary>

| Column Name | Data Type |
|---|---|
| ClaimID | string |
| ClaimNumber | string |
| PolicyNumber | string |
| PolicyEffectiveDate | date |
| InsuredName | string |
| InsuredAccountNumber | string |
| LineOfBusiness | string |
| LossDate | date |
| ReportedDate | date |
| LossCause | string |
| LossLocationPostcode | string |
| ClaimStatus | string |
| ClosedDate | date |
| ClaimantName | string |
| ClaimantType | string |
| ReportedByName | string |
| ReportedByPhone | string |
| HandlerName | string |
| TotalPaid | decimal(18,2) |
| OutstandingReserve | decimal(18,2) |
| RecoveryAmount | decimal(18,2) |
| LitigationFlag | string |
| Currency | string |
| CreateTime | timestamp_ntz |
| UpdateTime | timestamp_ntz |
| _ingested_at | timestamp |
| _source_file | string |

</details>

## Feed Type
**Snapshot (assumed; the tests cannot decide).** Batch identifier `_source_file` (confirmed by the user). Test 1 (file growth): 1 batch with 1,000 records, so no growth pattern can be observed. Test 2 (record overlap, key `ClaimNumber`): 1,000 keys (100.00%) appear in 1 of 1 batches. Test 3 (distinct keys per batch): 1,000 distinct keys, 1,000 records, 1.00 records per key. One record per key per batch fits every feed type except Incremental Sets and CDC; there are no operation indicator columns, so CDC is excluded. Snapshot is assumed because the source is a full Excel extract; re-run Tests 1 to 3 when a second batch lands.

## Technical Fields

| Technical Column | Column Name |
|---|---|
| File Name | `_source_file` |
| Load Timestamp | `_ingested_at` |
| Extraction Timestamp | Not Found |
| Last Updated | `UpdateTime` |
| Batch Identifier | `_source_file` |

File Multi-Load Examples: none. 1 file, 1 load timestamp; no file has more than one load timestamp (extraction timestamp not available).

| Technical Column | Candidate Column Name | Comment | 3 examples |
|---|---|---|---|
| File Name | `_source_file` | Volume path with landing-date folder and sheet suffix; one value in this table. Accepted. | `/Volumes/zurich_demo/bronze/landing/2026-11-26/Zurich_Demo_Raw_Data.xlsx#GW_CLAIM` (only value) |
| Load Timestamp | `_ingested_at` | Audit load time, one value for the whole table. Accepted. | `2026-11-26 14:45:40.548448` (only value) |
| Last Updated | `UpdateTime` | Source change time, 1,000 distinct values, 0 nulls, never before create time. Accepted. | `2026-11-20 02:28:09`; `2026-11-20 02:00:44`; `2026-11-19 21:34:07` |
| Load Timestamp | `CreateTime` | Source record creation time, not a batch load time. Rejected. | `2026-11-19 17:19:09`; `2026-11-19 16:02:44`; `2026-11-19 16:16:07` |
| Batch Identifier | `_source_file` | File name versioned by landing-date folder (2026-11-26); confirmed by the user. Accepted. | `/Volumes/zurich_demo/bronze/landing/2026-11-26/Zurich_Demo_Raw_Data.xlsx#GW_CLAIM` (only value) |

* No extraction timestamp exists, so the applied date comes from the date in the file path (2026-11-26).
* `_ingested_at` differs between the four Bronze tables by a few seconds, so it would not identify one batch across tables; `_source_file` (date folder) is consistent.

## Unique Key Detection

**Unique Key**: ClaimNumber

| Candidate | Record Count | Unique Records | Null_Records | Uniqueness % | Null % |
|---|---|---|---|---|---|
| ClaimNumber | 1,000 | 1,000 | 0 | 100.00 | 0.00 |
| ClaimID | 1,000 | 1,000 | 0 | 100.00 | 0.00 |
| ClaimNumber + _source_file | 1,000 | 1,000 | 0 | 100.00 | 0.00 |

* `ClaimID` is also 100% unique (internal id); `ClaimNumber` is chosen as the business-facing key.
* `InsuredAccountNumber` is null in 182 rows (18.2%), `PolicyNumber` in 0; relevant for the claim link FKs, not for the key.
