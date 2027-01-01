# Failure Recovery and Reliability

## Overview

Failure-handling mechanisms were incorporated into the City Intelligence – Vijayawada pipeline to improve reliability, execution monitoring, and recovery from pipeline errors.

## 1. Azure Data Factory

- Configured activity retry policies to handle transient failures.
- Used parent-child pipeline orchestration.
- Configured failure-path execution for audit logging.
- Integrated a Web activity to trigger failure notifications.

## 2. Databricks Error Handling

- Implemented exception handling in PySpark transformations.
- Incorporated quarantine handling for problematic records.
- Added data validation checks before downstream processing.

## 3. Pipeline Audit Logging

Azure SQL Database is used for pipeline execution auditing.

Configured:
- `SP_AuditLog_Success`
- `SP_AuditLog_Failure`

These stored procedures support recording successful and failed pipeline execution statuses.

## 4. Failure Notifications

Configured an Azure Logic App workflow integrated with Azure Data Factory.

The workflow:
- Receives failure notification requests through an HTTP trigger.
- Uses Gmail to send email notifications.
- Is connected to the ADF failure-audit path.

End-to-end failure notification testing remains pending.

## 5. Idempotent Processing

Implemented Delta Lake MERGE-based write logic in the Gold layer.

The purpose is to prevent repeated pipeline executions from unnecessarily inserting duplicate records when the configured merge keys match.

The implementation has not been independently execution-tested.

## 6. Planned Enhancement

### Auto Loader and Checkpointing

Azure Databricks Auto Loader with checkpointing is a planned enhancement.

Expected benefits:
- Incremental file discovery.
- Tracking of processed files.
- Recovery after interrupted streaming workloads.
- Avoiding unnecessary reprocessing of previously discovered files.

This enhancement has not yet been implemented.

## Conclusion

The project includes configured retry handling, audit logging, notification integration, PySpark error handling, quarantine handling, and Delta MERGE-based write logic.

Some failure paths and recovery behaviours still require end-to-end testing.
