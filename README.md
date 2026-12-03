# Databricks Schema Migration Validator

A tiered framework to validate Databricks schema and data migrations across Hive Metastore and Unity Catalog.

This toolkit consists of:

- **Core validator notebook** (`databricks_schema_migration_validator.py`)  
  Runs on a cluster to extract metadata, profile data, and compute cryptographic fingerprints.
- **Interactive GUI notebook** (`databricks_schema_migration_validator_gui.py`)  
  Orchestrates remote runs via the Databricks Jobs API, streams progress, and compares snapshots.

The goal is to give teams a **repeatable, auditable way** to answer:

> “Did my tables, schemas, and data actually match after migration?”

---

## Table of Contents

- [Overview](#overview)
- [Core Capabilities](#core-capabilities)
  - [Tier 0: Scope & Inventory](#tier-0-scope--inventory)
  - [Tier 1: Metadata & Structural Profiling](#tier-1-metadata--structural-profiling)
  - [Tier 2: Statistical Data Profiling](#tier-2-statistical-data-profiling)
  - [Tier 3: Cryptographic Fingerprinting](#tier-3-cryptographic-fingerprinting)
- [Architecture](#architecture)
- [Repository Layout](#repository-layout)
- [Prerequisites](#prerequisites)
- [Installation](#installation)
- [Configuration](#configuration)
  - [Source & Execution](#source--execution)
  - [Scope & Exclusions](#scope--exclusions)
  - [Checks & Tier Options](#checks--tier-options)
  - [Output Settings](#output-settings)
- [Using the GUI Notebook](#using-the-gui-notebook)
  - [Step 1 – Environments](#step-1--environments)
  - [Step 2 – Scope & Filters](#step-2--scope--filters)
  - [Step 3 – Extraction Policy](#step-3--extraction-policy)
  - [Step 4 – Extraction Engine](#step-4--extraction-engine)
  - [Step 5 – Snapshot Explorer](#step-5--snapshot-explorer)
  - [Step 6 – Differential Comparison](#step-6--differential-comparison)
- [Running the Core Validator Directly](#running-the-core-validator-directly)
- [Data Privacy & Security](#data-privacy--security)
- [Performance Considerations](#performance-considerations)
- [Troubleshooting](#troubleshooting)
- [Contributing](#contributing)
- [License](#license)

---

## Overview

The Databricks Schema Migration Validator is designed for:

- **Metastore migrations** (Hive Metastore → Unity Catalog)
- **Workspace consolidations** (cross‑workspace moves)
- **Environment parity checks** (dev → test → prod)

It produces:

1. **Per‑table JSON artifacts** (schema + stats + fingerprint)
2. **A consolidated full JSON archive** per run
3. **Flattened audit records** in a Delta table for easy comparison
4. **CSV/ZIP reports** for differential audits between two runs

---

## Core Capabilities

### Tier 0: Scope & Inventory

- Discovers tables and views via:
  - `information_schema` where available
  - Fallback to `SHOW TABLES`, `SHOW VIEWS`, `DESCRIBE EXTENDED`
- Classifies objects as:
  - `EXTERNAL`, `MANAGED`, `VIEW`, `STREAMING_TABLE`
- Records explicit scope decisions:
  - `INCLUDED` vs `EXCLUDED` + reason (type out of scope, explicit blocklist, not in allowlist)

### Tier 1: Metadata & Structural Profiling

- **Schema‑level metadata**
  - `DESCRIBE SCHEMA EXTENDED`
  - Owner, location, comments, properties
- **Table storage & engine**
  - `DESCRIBE DETAIL` (format, location, `minReaderVersion`, `minWriterVersion`)
  - Partition & clustering columns
  - Delta properties (deletion vectors, Change Data Feed, column mapping)
- **Column definitions**
  - Name, data type (including nested types), nullability, comments
  - Ordinal position (column ordering)
- **Constraints & security**
  - PK/FK/UNIQUE constraints (Unity Catalog `information_schema`)
  - Delta CHECK constraints (`delta.constraints.*` from `SHOW TBLPROPERTIES`)
  - Grants from `SHOW GRANTS` (where Table ACLs are enabled)
  - Unity Catalog tags (PII, Confidential, Restricted)

### Tier 2: Statistical Data Profiling

Executed against in‑scope columns only:

- Row counts (`COUNT(1)`)
- Null counts (`COUNT(1) - COUNT(col)`)
- Distinct counts (`COUNT(DISTINCT col)`; optional due to cost)
- Numeric metrics:
  - Min, max, avg
  - Optional stddev and percentiles (P5, P25, P50, P75, P95)
- String and date bounds (min/max)
- Optional duplicate checks:
  - Group by all profiled columns, count > 1

### Tier 3: Cryptographic Fingerprinting

Provides **order‑independent** data parity checks:

- Computes SHA‑256 hashes over rows:
  - Columns ordered alphabetically
  - All values cast to strings
  - `NULL` replaced with `§NULL§` sentinel
- Extracts numeric projections and sums them:
  - Produces a `DECIMAL(38,0)` aggregate checksum that is identical regardless of row order or partitioning
- Optional:
  - Persist individual row hashes to a Delta audit table for deep diffing

---

## Architecture

At a high level:

1. **Core Validator Notebook**
   - Reads a JSON `CONFIG` payload via Databricks widgets
   - Detects catalog capabilities (Unity Catalog vs Hive Metastore)
   - Performs Tier 0–3 checks per table
   - Streams progress to a workspace JSON file
   - Writes per‑table JSON artifacts and a full archive
   - Appends flattened audit rows to a Delta table

2. **GUI Notebook**
   - Runs in a user workspace
   - Uses the Databricks Jobs API to:
     - Submit the validator notebook as a job
     - Cancel, re‑attach, and poll runs
   - Reads the progress JSON and job output
   - Provides a multi‑step UI to configure source, scope, tiers, and overrides
   - Loads and compares full JSON snapshots (single or dual run comparison)

---

## Repository Layout

A recommended layout for this repo:

```text
notebooks/
  databricks_schema_migration_validator.py       # Core extraction engine
  databricks_schema_migration_validator_gui.py   # Interactive orchestration & comparison GUI
  examples/
    sample_config.json                           # Example config_json payloads

config/
  default_config.json                            # Mirrors DEFAULT_CONFIG in the engine
  presets/
    dry_run_fast_ddl.json                        # Tier 0–1 only, no data reads
    balanced_sample_profile.json                 # Sample mode, core Tier 2 checks
    full_parity_sha256.json                      # Full scan + Tier 3 hashing

docs/
  architecture.md                                # Extended architecture and internal docs
  usage-guide.md                                 # Step‑by‑step usage from scratch
  faq.md                                         # Common pitfalls & answers

README.md
LICENSE
.gitignore
