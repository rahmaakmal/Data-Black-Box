# Incident Intelligence

Owner: Person 4
Project: Solar Plants Data Black Box

## Scope

- Logical and Runtime Data Lineage
- Root Cause Analysis
- Evidence Scoring
- Impact Analysis
- Incident Management and Audit History
- Incident Reporting
- Notification Outbox and Telegram Integration

## Shared Configuration

The authoritative logical lineage configuration is maintained at:

../data_quality/config/lineage.yaml

Do not create a second independent copy of this configuration.

## Security

Database credentials must be supplied through environment configuration.
Never store passwords, tokens, or Telegram secrets in source code.
