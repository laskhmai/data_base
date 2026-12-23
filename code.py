I have reviewed your analysis.

Keep all five currently modified files exactly as they are.
Do not revert, commit, merge or modify anything further.

We will reuse our existing tested backfill implementation
from our personal DEV copy for this assignment.

Do not create a new backfill implementation or rewrite
the existing collection logic inside the notebook.

Prepare one clean Databricks notebook with four complete
cells using our current modified framework.

Cell 1:
Authentication, repository setup, configuration loading
and verification of test destinations.

Cell 2:
Centralized backfill parameters.
- Start date: 2026-11-23
- End date: 2026-12-22
- VM and PostgreSQL Flexible Servers only.
- All active metric configurations dynamically.
- Support selected-resource testing and full-resource
  execution through a single parameter.
- Default to selected-resource testing.

Cell 3:
Call our existing run() backfill implementation.
Execute VM and PostgreSQL independently.
Capture execution times, written records, partial units,
failed units and execution results.

A partial VM result should not prevent PostgreSQL
execution. Preserve and report all genuine errors.
Do not silently treat partial results as success.

Cell 4:
Combined validation of the destination data and logs.
- Total records
- Distinct resources
- Metric coverage by date
- Duplicate records using the existing five-field key
- Null metric values
- Partial and failed units
- Missing resource and configuration coverage where
  measurable
- Final execution summary

Use only our test destinations:
metrics_2
pipeline_run_log_metrics_test

Verify the actual function signatures and configuration
against our current working copy before generating code.

Keep the notebook concise and understandable.
Do not add performance optimizations or new features.
Do not execute anything.

Provide the four complete notebook cells as text only.
