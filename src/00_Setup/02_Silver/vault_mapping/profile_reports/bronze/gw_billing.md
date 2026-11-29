# Profiling Report

**Profiled:** 2026-11-27  
**DBT Object:** bronze.gw_billing (Unity Catalog; no dbt project)  
**Source table:** zurich_demo.bronze.gw_billing

## Summary

| Metric | Value |
|------------|-----------------|
| **Column Count** | 23 |
| **Record Count** | 1,000 |
| **Unique Records** | 1,000 |
| **Duplicate Records** | 0 |

### Column Names and Data Types

<details>
<summary>Click to Expand</summary>

| Column Name | Data Type |
|---|---|
| InvoiceID | string |
| InvoiceNumber | string |
| InvoiceType | string |
| BillingAccountNumber | string |
| BillingAccountName | string |
| PolicyNumber | string |
| TermNumber | int |
| ProducerCode | string |
| BillingMethod | string |
| PaymentPlan | string |
| InstallmentNumber | int |
| InvoiceDate | date |
| DueDate | date |
| InvoiceAmount | decimal(18,2) |
| AmountPaid | decimal(18,2) |
| PaidDate | date |
| InvoiceStatus | string |
| PaymentMethod | string |
| Currency | string |
| CreateTime | timestamp_ntz |
| UpdateTime | timestamp_ntz |
| _ingested_at | timestamp |
| _source_file | string |

</details>

## Feed Type
**Snapshot (assumed; the tests cannot decide).** Batch identifier `_source_file` (confirmed by the user). Test 1 (file growth): 1 batch with 1,000 records, so no growth pattern can be observed. Test 2 (record overlap, key `InvoiceID`): 1,000 keys (100.00%) appear in 1 of 1 batches. Test 3 (distinct keys per batch): 1,000 distinct keys, 1,000 records, 1.00 records per key. One record per key per batch fits every feed type except Incremental Sets and CDC; there are no operation indicator columns, so CDC is excluded. Snapshot is assumed because the source is a full Excel extract; re-run Tests 1 to 3 when a second batch lands.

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
| File Name | `_source_file` | Volume path with landing-date folder and sheet suffix; one value in this table. Accepted. | `/Volumes/zurich_demo/bronze/landing/2026-11-26/Zurich_Demo_Raw_Data.xlsx#GW_BILLING` (only value) |
| Load Timestamp | `_ingested_at` | Audit load time, one value for the whole table. Accepted. | `2026-11-26 14:45:31.867479` (only value) |
| Last Updated | `UpdateTime` | Source change time, 999 distinct values, 0 nulls, never before create time. Accepted. | `2026-11-20 06:00:00`; `2026-11-20 06:00:00`; `2026-11-18 15:48:38` |
| Load Timestamp | `CreateTime` | Source record creation time, not a batch load time. Rejected. | `2026-11-20 06:00:00`; `2026-11-20 06:00:00`; `2026-11-18 15:35:01` |
| Batch Identifier | `_source_file` | File name versioned by landing-date folder (2026-11-26); confirmed by the user. Accepted. | `/Volumes/zurich_demo/bronze/landing/2026-11-26/Zurich_Demo_Raw_Data.xlsx#GW_BILLING` (only value) |

* No extraction timestamp exists, so the applied date comes from the date in the file path (2026-11-26).
* `_ingested_at` differs between the four Bronze tables by a few seconds, so it would not identify one batch across tables; `_source_file` (date folder) is consistent.

## Unique Key Detection

**Unique Key**: InvoiceID

| Candidate | Record Count | Unique Records | Null_Records | Uniqueness % | Null % |
|---|---|---|---|---|---|
| InvoiceID | 1,000 | 1,000 | 0 | 100.00 | 0.00 |
| InvoiceNumber | 1,000 | 1,000 | 0 | 100.00 | 0.00 |
| PolicyNumber + TermNumber + InstallmentNumber | 1,000 | 1,000 | 0 | 100.00 | 0.00 |
| InvoiceID + _source_file | 1,000 | 1,000 | 0 | 100.00 | 0.00 |

* `InvoiceNumber` and `PolicyNumber + TermNumber + InstallmentNumber` are also 100% unique; `InvoiceID` is chosen as the system identifier.
* With one batch, `InvoiceID` and `InvoiceID + _source_file` give the same result; once more batches land, `_source_file` becomes part of the key.
