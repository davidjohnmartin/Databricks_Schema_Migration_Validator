# Databricks Schema Migration Validator

A tiered framework to validate Databricks schema and data migrations across Hive Metastore and Unity Catalog.

This toolkit consists of:

- **Core validator notebook**: `notebooks/databricks_schema_migration_validator.py`  
  Runs on a cluster to extract metadata, profile data, and compute cryptographic fingerprints.
- **Interactive GUI notebook**: `notebooks/databricks_schema_migration_validator_gui.py`  
  Orchestrates remote runs via the Databricks Jobs API, streams progress, and compares snapshots.

The goal is to give teams a repeatable, auditable way to answer:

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
- [Configuration Overview](#configuration-overview)  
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

- Metastore migrations (Hive Metastore → Unity Catalog)  
- Workspace consolidations (cross‑workspace moves)  
- Environment parity checks (dev → test → prod)  

It produces:

1. Per‑table JSON artifacts (schema + stats + fingerprint)  
2. A consolidated full JSON archive per run  
3. Flattened audit records in a Delta table for easy comparison  
4. CSV/ZIP reports for differential audits between two runs (via GUI)

---

## Core Capabilities

### Tier 0: Scope & Inventory

- Discovers tables and views using:
  - `information_schema` where available
  - Fallback to `SHOW TABLES`, `SHOW VIEWS`, `DESCRIBE TABLE EXTENDED`
- Classifies objects:
  - `EXTERNAL`, `MANAGED`, `VIEW`, `STREAMING_TABLE`
- Records explicit scope decisions:
  - `INCLUDED` vs `EXCLUDED` plus rationale  
    (e.g. out‑of‑scope type, explicit blocklist, not in allowlist)

### Tier 1: Metadata & Structural Profiling

- Schema‑level metadata:
  - `DESCRIBE SCHEMA EXTENDED`
  - Owner, location, comments, properties
- Table storage & engine:
  - `DESCRIBE DETAIL` (format, location, `minReaderVersion`, `minWriterVersion`)
  - Partition and clustering columns
  - Delta properties (deletion vectors, Change Data Feed, column mapping mode)
- Column definitions:
  - Name, data type (nested structures included), nullability, comments
  - Ordinal position (column sequence)
- Constraints & security:
  - PK/FK/UNIQUE constraints via Unity Catalog `information_schema` (where available)
  - Delta CHECK constraints from `delta.constraints.*` in table properties
  - Grants from `SHOW GRANTS` (if Table ACLs are enabled)
  - Unity Catalog tags (e.g. PII, Confidential)

### Tier 2: Statistical Data Profiling

Executed only over in‑scope columns:

- Row counts (`COUNT(1)`)
- Null counts (`COUNT(1) - COUNT(col)`)
- Distinct counts (`COUNT(DISTINCT col)`), optional and flagged as heavy
- Numeric metrics:
  - Min, max, avg
  - Optional stddev and percentiles (P5, P25, P50, P75, P95)
- String and date bounds:
  - Lexicographic min/max for strings
  - Min/max for date/timestamp
- Duplicate detection:
  - Optional full‑row duplicate check across all profiled columns

### Tier 3: Cryptographic Fingerprinting

Provides order‑independent parity checking:

- SHA‑256 hashes over all in‑scope columns
  - Columns sorted alphabetically
  - All values cast to strings
  - NULL values replaced with a sentinel (`§NULL§`)
- Numeric projection of hash:
  - Extracts numeric representation from each hash
  - Sums into a `DECIMAL(38,0)` aggregate checksum
- Optional:
  - Persist individual row hashes to a Delta audit table (`row_level_hashes`) for deep diffing

---

## Architecture

At a high level:

1. **Core Validator Notebook**
   - Reads configuration from widgets (`config_json`, `target_schema`, `run_id`)
   - Detects catalog capabilities (Unity Catalog vs Hive Metastore)
   - Performs Tier 0–3 checks per table
   - Streams progress to a workspace JSON file for the GUI to read
   - Writes:
     - Per‑table JSON artifacts under a per‑run folder
     - A consolidated full JSON archive for the whole run
     - Flattened audit records to a Delta table

2. **GUI Notebook**
   - Runs as a Databricks notebook with rich widgets
   - Uses the Databricks Jobs API to:
     - Submit the validator notebook as a job
     - Monitor and cancel runs
   - Reads progress JSON and job output to display:
     - Status, progress bar, and live logs
   - Provides UI for:
     - Configuring connection, scope, tiers, and overrides
     - Inspecting a single snapshot
     - Comparing two snapshots and exporting CSV/ZIP reports

---

## Repository Layout

Suggested structure (no `config/` folder):

- `notebooks/`  
  - `databricks_schema_migration_validator.py`  
    Core extraction and persistence engine.  
  - `databricks_schema_migration_validator_gui.py`  
    Interactive GUI for driving runs and performing comparisons.  
  - `examples/` (optional)  
    Example JSON configs or sample outputs, if you choose to add them.

- `docs/` (optional but recommended)  
  - `architecture.md` – deeper design and implementation notes  
  - `usage-guide.md` – detailed, step‑by‑step instructions  
  - `faq.md` – common issues and resolutions  

- `README.md`  
  This file.

- `LICENSE`  
  License text (MIT, Apache‑2.0, or your choice).

- `.gitignore`  
  Git ignore rules for Python cache, local tooling, etc.

---

## Prerequisites

- Databricks workspace (with Hive Metastore and/or Unity Catalog)
- Databricks cluster with:
  - Delta Lake support
  - Access to the relevant catalogs and schemas
- Permissions:
  - To run notebooks and Jobs
  - To call:
    - `SHOW TABLES`, `SHOW VIEWS`
    - `DESCRIBE SCHEMA`, `DESCRIBE DETAIL`, `SHOW TBLPROPERTIES`
    - `SHOW GRANTS` (if Table ACLs are used)
    - `system.information_schema.*` for UC tags and constraints (if desired)

---

## Installation

1. Clone or download the repository:

   ```bash
   git clone https://github.com/<org-or-user>/Databricks_Schema_Migration_Validator.git
   cd Databricks_Schema_Migration_Validator
   ```

   Or simply upload the contents into your GitHub repo and then import the notebooks into Databricks.

2. Import the notebooks into Databricks:

   - In the Databricks workspace UI, import:
     - `notebooks/databricks_schema_migration_validator.py`
     - `notebooks/databricks_schema_migration_validator_gui.py`
   - Place them in a folder such as:  
     `/Workspace/Users/<user>/Databricks_Schema_Migration_Validator`

3. Attach both notebooks to a cluster with appropriate permissions.

---

## Configuration Overview

The core notebook uses a nested `CONFIG` object, with sensible defaults embedded as `DEFAULT_CONFIG`. The GUI generates and submits this config automatically, but you can also pass it explicitly via the `config_json` widget.

High‑level sections in `CONFIG`:

- `source`
  - `catalog`, `schema`, optional `schemas`
  - `environment_label` (dev/test/prod)
  - `as_of_timestamp` (Delta time travel)
- `execution`
  - `mode`: `full`, `sample`, or `dry`
  - `sample_limit`: max rows when in `sample` mode
- `scope`
  - `included_table_types`: e.g. `["EXTERNAL"]`
  - `included_objects`: allowlist of tables, if any
- `exclusions`
  - `excluded_objects`: blocklist of tables
  - `ignore_prefixes` / `ignore_suffixes`
  - `common_ignore_columns`
  - `table_column_exclusions` (per‑table column exclusions)
- `checks`
  - `enable_tier1_metadata`, `enable_tier2_statistics`, `enable_tier3_data_content`
  - `tier2_options` – which stats to compute
  - `table_profiling_spec` – per‑table overrides (mode, options)
- `output`
  - `catalog`, `schema`, `results_table`, `row_hash_table`
  - `archive_base_path` – workspace directory for JSON artifacts
  - `classification` – data classification label (Confidential/Internal/etc.)

The GUI helps populate all of this without editing JSON by hand.

---

## Using the GUI Notebook

Open `notebooks/databricks_schema_migration_validator_gui.py` in Databricks and follow the steps.

### Step 1 – Environments

- Auto‑detect workspace host, token, cluster ID, and user from the current notebook context.
- Choose the extractor notebook path:
  - The GUI can auto‑discover `databricks_schema_migration_validator` in your workspace.
- Configure:
  - Output catalog/schema/table for audit results
  - Snapshot archive base path (e.g. `/Workspace/Users/<user>/audit_metadata`)
  - Data classification label

The checklist at the top of the tab indicates when this step is complete and valid.

### Step 2 – Scope & Filters

- Refresh schemas for the chosen catalog.
- Select target schemas (one or more).
- Choose object types in scope:
  - EXTERNAL, MANAGED, VIEW, STREAMING_TABLE
- Configure:
  - Allowlist tables
  - Blocklist tables
  - Per‑table column exclusions (JSON)
  - Delta Time Travel timestamp (`DATE + TIME` fields)

The GUI provides export/import of the scope configuration as JSON, and an option to import scope from a previous run snapshot.

### Step 3 – Extraction Policy

- Set global execution mode:
  - `full` – full scan of all rows
  - `sample` – top‑N sample per table
  - `dry` – Tier 0–1 only, no data reads
- Define:
  - Sample row limit (if in `sample` mode)
  - Job timeout (minutes) for the Databricks run
  - Ignore prefixes/suffixes and common ignore columns
- Configure Tier 0–3:
  - What checks to run in each tier
  - The GUI flags heavy runtime checks (distinct counts, PK candidates, percentiles, duplicate scans, hashing) and shows an advisory when they are enabled in `full` mode.

Per‑table customizer:

- Choose a table from the discovered list.
- Override:
  - Mode (`inherit`, `full`, `sample`, `dry`)
  - Tier 1 inclusion
  - Tier 2 options (row count, null counts, distincts, etc.)
  - Tier 3 SHA‑256 hashing
- Save overrides per table; all others inherit the global baseline.

### Step 4 – Extraction Engine

- Optional pre‑flight benchmark:
  - Uses `DESCRIBE DETAIL` across tables and a 1,000‑row micro‑probe to estimate runtime.
  - Reports data size, file count, throughput, and an approximate duration unless heavy checks are active.
- Trigger extraction:
  - Submits the core validator notebook as a Databricks Job, with the assembled config.
- Monitor:
  - Job state (life cycle and result state)
  - Execution duration
  - Current table and percentage progress
  - Live logs from the progress JSON file and Job output API
- Control:
  - Cancel the run
  - Re‑attach to an existing run by ID
  - Reset and unlock the UI if needed

### Step 5 – Snapshot Explorer

- Browse to a full JSON snapshot (the consolidated archive for a run).
- Once loaded, select tables and inspect:
  - Schema & columns (types, nullability, comments, ordering)
  - Data profile & stats (row count, null counts, distincts, bounds, top values)
  - Storage & protocol (format, partitions, Delta features, size, files)
  - Security & tags (grants, UC tags, constraints)
  - Raw JSON & hash (full extracted object plus fingerprint and metrics)

### Step 6 – Differential Comparison

- Load two snapshots:
  - Snapshot A – baseline (for example, Hive Metastore)
  - Snapshot B – target (for example, Unity Catalog)
- Set a numeric tolerance (%) for differences in metrics.
- Run comparison:
  - Tier 0 – scope decisions and table presence
  - Tier 1 – DDL, types, nullability parity
  - Tier 2 – row count and metric drift (with tolerance)
  - Tier 3 – SHA‑256 aggregate checksum parity
- Filter the view:
  - All checks
  - Mismatches only
  - Omitted / missing checks only
  - Exact matches only
- Export:
  - Per‑tier CSV files
  - Combined ZIP containing all tier comparison reports

---

## Running the Core Validator Directly

If you prefer direct execution (e.g. via Databricks Workflows):

1. Open `notebooks/databricks_schema_migration_validator.py`.
2. Configure widgets:
   - `config_json` – a JSON string containing your config (or leave blank to use `DEFAULT_CONFIG`).
   - `target_schema` – optional; overrides `CONFIG["source"]["schema"]`.
   - `run_id` – optional; if blank, a UUID is generated.
3. Run the notebook:
   - This triggers `run_full_extraction(CONFIG)` followed by `persist_results(...)`.
4. Inspect outputs:
   - Workspace JSON artifacts under `archive_base_path`.
   - Full JSON archive file for the run.
   - Flattened audit records in the Delta table (e.g. `hive_metastore.schema_metadata_store.extraction_results`).

---

## Data Privacy & Security

- All operations run under the current Databricks execution identity (user or service principal).
- No elevation of privileges; if you cannot query a table in a normal notebook, the validator cannot either.
- On Unity Catalog, the validator can:
  - Inspect `system.information_schema.column_tags`.
  - Automatically exclude columns tagged with sensitivity labels (e.g. PII, Confidential, Restricted, etc.) from deeper profiling.
- Artifacts (JSON snapshots, audit Delta tables) may contain:
  - Row counts
  - Aggregated metrics
  - Hash fingerprints  
  They should be handled according to your organization’s data classification and retention policies.

---

## Performance Considerations

- Tier 2 heavy checks (distinct counts, candidate PK detection, percentiles, duplicate scans) and Tier 3 hashing can be expensive on large tables.
- Recommended practices:
  - Use `sample` mode for wide or very large fact tables.
  - Use per‑table overrides to:
    - Disable heavy checks on big tables.
    - Enable Tier 3 hashing only on critical tables.
  - Run benchmark first to get an approximate runtime estimate.
- The GUI highlights heavy options and warns when they are active in `full` mode.

---

## Troubleshooting

- No schemas found or access denied:
  - Check catalog/schema permissions for the cluster principal.
  - Confirm Unity Catalog access if using UC.
- System tags or information_schema unavailable:
  - The validator will mark those checks as `NOT_APPLICABLE` and continue.
- Table ACL errors:
  - If Table ACLs are disabled, grants checks are skipped, and the run continues.
- Slow runs:
  - Use the benchmark feature.
  - Reduce heavy Tier 2 checks and disable Tier 3 where possible.
  - Consider running in `sample` mode or on a larger cluster.

---

## Contributing

1. Fork this repository.
2. Create a branch for your change:
   - For example, `feature/new-tier-check` or `fix/progress-logging`.
3. Update:
   - Notebooks in `notebooks/`
   - Documentation in `docs/` if applicable
4. Open a pull request with:
   - A clear description of the change
   - Impact on performance and/or security
   - Any new configuration options or behaviors

---

## License

This project is licensed under the terms specified in the `LICENSE` file  
(for example, MIT or Apache‑2.0, depending on what you choose).
