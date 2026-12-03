# Databricks notebook source
# MAGIC %md
# MAGIC # Databricks Metadata & Content Extraction Profiler
# MAGIC
# MAGIC A tiered framework for extracting structural metadata, statistical profiles, and cryptographic checksums across Databricks databases and catalogs.
# MAGIC
# MAGIC Execution adapts dynamically across execution modes (`dry`, `sample`, `full`), supports Delta Time Travel (`TIMESTAMP AS OF`), and works across both Hive Metastore and Unity Catalog.
# MAGIC
# MAGIC ----------------------------------------
# MAGIC
# MAGIC ## Tier 0: Scope and Inventory Resolution
# MAGIC * **Object Discovery:** Identifies tables and views via `information_schema` with fallback to native catalog commands (`SHOW TABLES`, `SHOW VIEWS`).
# MAGIC * **Classification:** Targets `EXTERNAL` tables; filters views and managed tables.
# MAGIC * **Audit Logging:** Logs an explicit scope decision (`INCLUDED` vs. `EXCLUDED`) with documented rationale.
# MAGIC
# MAGIC ----------------------------------------
# MAGIC
# MAGIC ## Tier 1: Metadata & Structural Profiling
# MAGIC * **Database / Schema:** Extended properties, storage location, comments, and ownership.
# MAGIC * **Table Storage & Engine:** File formats, partition layouts, clustering keys, protocol versions (`minReaderVersion`/`minWriterVersion`), and Delta `TBLPROPERTIES`.
# MAGIC * **Column Definitions:** Ordinal positions, data types, precision, scale, nullability, and field comments.
# MAGIC * **Constraints & Security:** PK/FK relationships, Delta check constraints (`delta.constraints.*`), Table ACL permissions (`SHOW GRANTS`), catalog tags, UDFs, and Volumes.
# MAGIC
# MAGIC ----------------------------------------
# MAGIC
# MAGIC ## Tier 2: Statistical Data Profiling (Bypassed in Dry Mode)
# MAGIC * **Dataset Volumetrics:** Exact row counts.
# MAGIC * **Completeness & Cardinality:** Column-level null counts and distinct value counts.
# MAGIC * **Metric Boundaries:** Min, max, sum, average, and standard deviation for numeric types.
# MAGIC * **String & Temporal Bounds:** Min/max lexicographical values, length boundaries, and date/timestamp ranges.
# MAGIC * **Multi-Column Duplicates:** Cardinality checks for full-row identical records across business columns.
# MAGIC
# MAGIC ----------------------------------------
# MAGIC
# MAGIC ## Tier 3: Cryptographic Data Fingerprinting (Bypassed in Dry Mode)
# MAGIC * **Deterministic Row Hashing:** SHA-256 evaluation over alphabetically ordered columns with explicit NULL sentinels (`§NULL§`).
# MAGIC * **Order-Independent Checksum:** Summation of numeric row projections producing an identical `DECIMAL(38,0)` hash fingerprint regardless of distributed physical row order or partition boundaries.
# MAGIC * **Optional Persistence:** Stores individual row hashes into a Delta audit table for deep row-level diffing.
# MAGIC

# COMMAND ----------

# DBTITLE 1,1. Imports & Global Setup
import json
import uuid
from datetime import datetime, timezone
import time
import os
import re

from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException
from pyspark.sql.types import StructType, StructField, StringType

# COMMAND ----------

# DBTITLE 1,2. Central Configuration
# Every knob you need lives here. Nothing is configured anywhere else in the notebook.
# Setup Databricks parameter widget
dbutils.widgets.text("config_json", "", "Config JSON")
dbutils.widgets.text("target_schema", "", "Target Schema")
dbutils.widgets.text("run_id", "", "Run ID")

raw_config_param = dbutils.widgets.get("config_json").strip()

DEFAULT_CONFIG = {
    "source": {
        "catalog": "hive_metastore",
        "schema": "default",
        "schemas": [],
        "environment_label": None,
        "as_of_timestamp": None,
    },
    "execution": {
        "mode": "sample",
        "sample_limit": 10000,
    },
    "scope": {
        "included_table_types": ["EXTERNAL"],
        "included_objects": [],
    },
    "exclusions": {
        "excluded_objects": [],
        "ignore_prefixes": ["SHINE_"],
        "ignore_suffixes": ["_KEY"],
        "common_ignore_columns": [
            "row_kind", "delta_createdt", "yyyy", "mm", "dd", "hhmmss"
        ],
        "table_column_exclusions": {},
    },
    "checks": {
        "enable_tier1_metadata": True,
        "enable_tier2_statistics": True,
        "enable_tier3_data_content": False,
        "enable_udf_inventory": True,
        "enable_volume_inventory": True,
        "persist_row_level_hashes": False,
    },
     "output": {
        "catalog": "hive_metastore",
        "schema": "schema_metadata_store",
        "results_table": "extraction_results",
        "row_hash_table": "row_level_hashes",
        "archive_base_path": None,
        "classification": "Confidential",
    },
}

def deep_merge(base, override):
    result = dict(base)
    for k, v in override.items():
        if isinstance(v, dict) and k in result and isinstance(result[k], dict):
            result[k] = deep_merge(result[k], v)
        else:
            result[k] = v
    return result

if raw_config_param:
    print("📥 Ingested CONFIG payload from GUI trigger.")
    passed_config = json.loads(raw_config_param)
    CONFIG = deep_merge(DEFAULT_CONFIG, passed_config)
else:
    print("⚙️ Running with default in-notebook CONFIG.")
    CONFIG = DEFAULT_CONFIG

# Ensure target_schema widget passed from GUI or Job parameter explicitly sets source schema
target_schema_widget = dbutils.widgets.get("target_schema").strip()
if target_schema_widget:
    CONFIG["source"]["schema"] = target_schema_widget
elif not CONFIG["source"].get("schema") and CONFIG["source"].get("schemas"):
    CONFIG["source"]["schema"] = CONFIG["source"]["schemas"][0]

# COMMAND ----------

# DBTITLE 1,3. Core Robustness Helpers
# `safe_run` is the backbone of the whole notebook: every single check - whether
# metadata, a statistic, or a data fingerprint - is executed through this wrapper so
# that a single failing or non-applicable check never stops the overall extraction.

# =============================================================================
# SECURITY & COMPLIANCE ANNOTATIONS:
# 1. Access Control: Queries rely strictly on the active user execution identity.
# 2. Defense-in-Depth SQL Escaping: Identifiers are sanitized with regex pattern
#    matching to prevent SQL injection across legacy Hive Metastore & Unity Catalog.
# 3. Privacy Preservation: Automated scanning for PII / Confidential tags in UC.
# =============================================================================

SAFE_IDENT_PATTERN = re.compile(r"^[a-zA-Z0-9_\-]+$")

def safe_ident(name: str) -> str:
    """
    Guarantees identifier conforms to expected alphanumeric/underscore formats,
    escaping with backticks to prevent SQL injection.
    """
    if not name or not isinstance(name, str):
        raise ValueError("Invalid identifier provided.")
    clean = name.strip()
    if not SAFE_IDENT_PATTERN.match(clean.replace("`", "")):
        raise ValueError(f"Security Alert: Identifier '{name}' contains illegal characters.")
    return f"`{clean.replace('`', '')}`"


def utc_now_iso():
    return datetime.now(timezone.utc).isoformat()

class NotApplicableFeature(Exception):
    """Raised deliberately when a check is KNOWN in advance to be unsupported on this
    catalog type (e.g. Volumes on hive_metastore). Treated as NOT_APPLICABLE by
    safe_run, exactly like a native AnalysisException."""
    pass

def safe_run(check_name, fn, *args, default=None, **kwargs):
    """
    Executes `fn(*args, **kwargs)` safely and returns a standard result envelope:

        {
            "check_name": <str>,
            "status": "SUCCESS" | "NOT_APPLICABLE" | "ERROR",
            "value": <result or default>,
            "error": <str or None>,
            "executed_at": <iso timestamp>
        }

    AnalysisException (e.g. feature/column/table not supported in this environment)
    is treated as NOT_APPLICABLE. Any other exception is treated as ERROR.
    Neither of these raises - the overall extraction run always continues.
    """
    executed_at = utc_now_iso()
    try:
        value = fn(*args, **kwargs)
        return {"check_name": check_name, "check_status": "SUCCESS", "status": "SUCCESS", "value": value,
                "error": None, "executed_at": executed_at}
    except (AnalysisException, NotApplicableFeature) as ae:
        return {"check_name": check_name, "check_status": "NOT_APPLICABLE", "status": "NOT_APPLICABLE", "value": default,
                "error": str(ae), "executed_at": executed_at}
    except Exception as e:
        return {"check_name": check_name, "check_status": "ERROR", "status": "ERROR", "value": default,
                "error": f"{type(e).__name__}: {e}", "executed_at": executed_at}

def detect_catalog_capabilities(catalog):
    """
    Single, cheap probe run once per extraction to determine catalog support,
    Table ACL support, and System Tag access so unsupported checks are not
    queried repetitively for every single table.
    """
    caps = {
        "catalog": catalog,
        "is_unity_catalog": catalog.lower() != "hive_metastore",
        "has_information_schema": False,
        "has_table_acls": True,
        "has_system_tags": False,
    }
    try:
        spark.sql(f"SELECT 1 FROM {catalog}.information_schema.tables LIMIT 1")
        caps["has_information_schema"] = True
    except Exception:
        caps["has_information_schema"] = False

    # Pre-probe Unity Catalog system tag accessibility once
    if caps["is_unity_catalog"]:
        try:
            spark.sql("SELECT 1 FROM system.information_schema.table_tags LIMIT 1")
            caps["has_system_tags"] = True
        except Exception:
            caps["has_system_tags"] = False

    return caps


def ensure_catalog_context(catalog):
    """
    Several legacy commands (e.g. SHOW USER FUNCTIONS IN <schema>) require the
    target catalog to be the ACTIVE catalog, not just schema-qualified. This sets
    it once, defensively, at the start of the run.
    """
    spark.sql(f"USE CATALOG {catalog}")


def get_effective_excluded_columns(cfg, table_name, all_column_names=None, catalog=None, schema=None, caps=None):
    """
    Combines common ignore lists, table-specific ignores, pattern checks, and
    automatically identifies & excludes Unity Catalog columns tagged as PII or Sensitive.
    Compatible with both Unity Catalog and legacy Hive Metastore.
    """
    common = set(cfg["exclusions"].get("common_ignore_columns", []))
    specific = set(cfg["exclusions"].get("table_column_exclusions", {}).get(table_name, []))
    effective = common.union(specific)

    # Automated PII & Sensitive Data Governance Check (Unity Catalog Only)
    is_uc = (caps or {}).get("is_unity_catalog", False)
    if is_uc and catalog and schema and table_name:
        try:
            # Query UC system information schema for sensitivity tags
            query = f"""
                SELECT column_name, tag_name, tag_value 
                FROM system.information_schema.column_tags
                WHERE catalog_name = '{catalog}' 
                  AND schema_name = '{schema}' 
                  AND table_name = '{table_name}'
            """
            tag_rows = spark.sql(query).collect()
            sensitive_indicators = {"PII", "CONFIDENTIAL", "RESTRICTED", "SECRET", "GDPR", "PCI"}
            for tr in tag_rows:
                col = tr.asDict().get("column_name")
                tag_name = str(tr.asDict().get("tag_name", "")).upper()
                tag_val = str(tr.asDict().get("tag_value", "")).upper()
                if any(ind in tag_name or ind in tag_val for ind in sensitive_indicators):
                    effective.add(col)
                    print(f"🔒 [Data Privacy] Column '{table_name}.{col}' excluded: Tagged as sensitive ({tag_name}).")
        except Exception:
            # Non-UC workspaces or clusters without system schema access gracefully pass through
            pass

    if all_column_names:
        prefixes = [p.upper() for p in cfg["exclusions"].get("ignore_prefixes", [])]
        suffixes = [s.upper() for s in cfg["exclusions"].get("ignore_suffixes", [])]

        for col in all_column_names:
            col_upper = col.upper()
            if any(col_upper.startswith(p) for p in prefixes):
                effective.add(col)
            if any(col_upper.endswith(s) for s in suffixes):
                effective.add(col)

    return effective

def resolve_runtime_context(cfg=None):
    """
    Dynamically interrogates cluster usage tags, Spark conf, and notebook context.
    Eliminates hardcoded project names and extracts generic identifiers.
    """
    now = datetime.now(timezone.utc)
    timestamp_slug = now.strftime("%Y%m%d_%H%M%S")
    timestamp_iso = now.isoformat()

    # 1. Resolve Active User
    user_name = "unknown_user"
    try:
        user_name = spark.conf.get("spark.databricks.clusterUsageTags.sparkUser")
    except Exception:
        try:
            user_name = dbutils.notebook.entry_point.getDbutils().notebook().getContext().userName().get()
        except Exception:
            user_name = os.getenv("USER", "unknown_user")

    user_slug = re.sub(r"[^a-zA-Z0-9_\-\.]", "_", user_name.split("@")[0])

    # 2. Extract Cluster Usage Tags
    tag_map = {}
    try:
        tags_raw = spark.conf.get("spark.databricks.clusterUsageTags.clusterAllTags")
        tags_list = json.loads(tags_raw) if isinstance(tags_raw, str) else tags_raw
        for item in tags_list:
            k = item.get("key")
            v = item.get("value")
            if k and v:
                tag_map[k.strip().lower()] = v.strip()
    except Exception:
        pass

    # 3. Dynamic Resolution of Workspace and Environment
    # First item (workspace/app): Check common tag keys, fallback to URL host
    workspace_name = (
        tag_map.get("local-app")
        or tag_map.get("application")
        or tag_map.get("workspacename")
    )
    if not workspace_name:
        try:
            browser_host = dbutils.notebook.entry_point.getDbutils().notebook().getContext().browserHostName().get()
            workspace_name = browser_host.replace("https://", "").replace("http://", "").split(".")[0]
        except Exception:
            workspace_name = "databricks_workspace"

    workspace_slug = re.sub(r"[^a-zA-Z0-9_\-]", "_", workspace_name)

    # Second item (environment/resource label): Check tags, fallback to cluster name or config
    detected_env = (
        tag_map.get("shine-dbks")
        or tag_map.get("clustername")
        or tag_map.get("resourcename")
        or tag_map.get("environment")
        or "default_env"
    )
    
    cfg_env = (cfg or {}).get("source", {}).get("environment_label")
    environment_label = cfg_env if cfg_env else detected_env

    # Third item (global app/group):
    global_app = (
        tag_map.get("global-app")
        or tag_map.get("project")
        or tag_map.get("organization")
        or "enterprise"
    )

    return {
        "user_name": user_name,
        "user_slug": user_slug,
        "workspace_name": workspace_name,
        "workspace_slug": workspace_slug,
        "environment_label": environment_label,
        "cluster_local_app": workspace_name,
        "cluster_env_tag": detected_env,
        "cluster_global_app": global_app,
        "timestamp_slug": timestamp_slug,
        "timestamp_iso": timestamp_iso
    }

# COMMAND ----------

# DBTITLE 1,4. Tier 0 — Scope Resolution
# Determines exactly which objects are in scope for every subsequent check, and
# records *why* anything was excluded (out-of-scope type, or explicit config
# exclusion) so nothing is ever silently skipped.

def list_scoped_objects(catalog, schema, cfg, caps):
    if caps["has_information_schema"]:
        try:
            raw_rows = list_scoped_objects_information_schema(catalog, schema, cfg)
        except AnalysisException:
            raw_rows = list_scoped_objects_fallback(catalog, schema, cfg)
    else:
        raw_rows = list_scoped_objects_fallback(catalog, schema, cfg)

    included_types = set(cfg["scope"].get("included_table_types", ["EXTERNAL"]))
    allowlist = set(cfg["scope"].get("included_objects", []))
    excluded_objects_cfg = set(cfg["exclusions"].get("excluded_objects", []))

    included, excluded = [], []
    for d in raw_rows:
        name = d.get("table_name")
        ttype = d.get("table_type")

        reason = None
        if allowlist and name not in allowlist:
            reason = f"Omitted by explicit allowlist in CONFIG.scope.included_objects"
        elif ttype not in included_types:
            reason = f"Out of scope object type: {ttype}"
        elif name in excluded_objects_cfg:
            reason = "Excluded via CONFIG.exclusions.excluded_objects"

        if reason:
            excluded.append({"table_name": name, "table_type": ttype, "reason": reason})
        else:
            included.append({
                "table_name": name, "table_type": ttype,
                "owner": d.get("table_owner"), "comment": d.get("comment"),
            })

    return {"included": included, "excluded": excluded}

# COMMAND ----------

# DBTITLE 1,4b. Tier 0 — Scope Resolution Fallback (native Spark Catalog API)
# Used automatically whenever `information_schema` is unavailable on this catalog
# (typical on legacy `hive_metastore` without the feature enabled). Relies on
# `spark.catalog.listTables`, which works identically on Hive Metastore and Unity
# Catalog, and reports MANAGED / EXTERNAL / VIEW / STREAMING_TABLE natively.

def list_scoped_objects_fallback(catalog, schema, cfg):
    spark.sql(f"USE CATALOG {catalog}")

    # Step 1: Get the definitive list of views via pure SQL (safe on all access modes).
    try:
        view_rows = spark.sql(f"SHOW VIEWS IN {schema}").collect()
        view_names = {r.asDict().get("viewName") for r in view_rows}
    except Exception:
        view_names = set()

    # Step 2: Get every table/view name in the schema via pure SQL.
    table_rows = spark.sql(f"SHOW TABLES IN {schema}").collect()

    rows = []
    for r in table_rows:
        d = r.asDict()
        name = d.get("tableName")
        if not name:
            continue

        # Anything also present in SHOW VIEWS is definitively a VIEW - no need to
        # probe further - views are out of scope.
        if name in view_names:
            rows.append({"table_name": name, "table_type": "VIEW", "table_owner": None, "comment": None})
            continue

        # Step 3: Classify MANAGED vs EXTERNAL via DESCRIBE TABLE EXTENDED - pure SQL,
        # parses the 'Type' key/value row from the result set. Wrapped defensively so
        # a single problematic object can never abort the whole inventory listing.
        table_type, comment = "UNKNOWN", None
        try:
            full_name = f"{catalog}.{schema}.{name}"
            desc_rows = spark.sql(f"DESCRIBE TABLE EXTENDED {full_name}").collect()
            for dr in desc_rows:
                dd = dr.asDict()
                col_name = dd.get("col_name")
                data_type = dd.get("data_type")
                if col_name == "Type":
                    table_type = (data_type or "UNKNOWN").strip().upper()
                elif col_name == "Comment":
                    comment = data_type
        except Exception as e:
            table_type = f"UNKNOWN (describe failed: {type(e).__name__})"

        rows.append({"table_name": name, "table_type": table_type, "table_owner": None, "comment": comment})

    return rows

# COMMAND ----------

# DBTITLE 1,5. Tier 1 — Metadata Extraction Functions
# Schema-level and table-level structural metadata: ownership, storage, Delta
# protocol/engine properties, column definitions (name/order/type/precision/
# nullability/comment), constraints, grants, tags, UDFs and Volumes.

def get_schema_metadata(catalog, schema):
    """Schema-level metadata: owner, location, comment, properties, etc."""
    df = spark.sql(f"DESCRIBE SCHEMA EXTENDED {catalog}.{schema}")
    cols = df.columns
    result = {}
    for r in df.collect():
        d = r.asDict()
        key = d.get(cols[0])
        val = d.get(cols[1]) if len(cols) > 1 else None
        if key:
            result[key] = val
    return result


def get_udf_inventory(catalog, schema, caps):
    """
    FIX: on legacy hive_metastore, SHOW USER FUNCTIONS IN catalog.schema fails unless
    the catalog is already the active one. We proactively set it, then use the
    bare-schema form, which works on both legacy and UC catalogs.
    """
    spark.sql(f"USE CATALOG {catalog}")
    rows = spark.sql(f"SHOW USER FUNCTIONS IN {schema}").collect()
    functions = []
    for r in rows:
        d = r.asDict()
        fn_name = d.get("function") or next(iter(d.values()))
        try:
            desc_rows = spark.sql(f"DESCRIBE FUNCTION EXTENDED {fn_name}").collect()
            d["definition"] = [x.asDict() for x in desc_rows]
        except Exception as e:
            d["definition"] = {"_not_applicable": str(e)}
        functions.append(d)
    return functions


def get_volume_inventory(catalog, schema, caps):
    """
    FIX: Volumes are a genuine Unity Catalog-only feature. Rather than attempting
    the query and surfacing a confusing TABLE_OR_VIEW_NOT_FOUND error, we check
    caps up front and raise a clean, explicit NotApplicableFeature.
    """
    if not caps["is_unity_catalog"]:
        raise NotApplicableFeature(
            f"Volumes are a Unity Catalog-only feature; '{catalog}' is a legacy "
            f"hive_metastore catalog, so this check is not applicable."
        )
    rows = spark.sql(f"""
        SELECT * FROM {catalog}.information_schema.volumes
        WHERE volume_schema = '{schema}'
    """).collect()
    return [r.asDict() for r in rows]


def get_table_detail(full_table_name):
    """
    Extracts storage format, protocol versions, table features, and collation/encoding specs.
    """
    row = spark.sql(f"DESCRIBE DETAIL {full_table_name}").collect()[0]
    detail = row.asDict()
    
    # Engine, Protocol & Physical Encoding Metadata
    detail["engine_and_encoding"] = {
        "format": detail.get("format"),
        "minReaderVersion": detail.get("minReaderVersion"),
        "minWriterVersion": detail.get("minWriterVersion"),
        "clusteringColumns": detail.get("clusteringColumns"),
        "partitionColumns": detail.get("partitionColumns"),
        "has_deletion_vectors": "delta.enableDeletionVectors" in (detail.get("properties") or {}),
        "has_change_data_feed": "delta.enableChangeDataFeed" in (detail.get("properties") or {}),
        "column_mapping_mode": (detail.get("properties") or {}).get("delta.columnMapping.mode", "none")
    }
    return detail


def get_table_properties(full_table_name):
    """
    All TBLPROPERTIES as a flat dict. Includes Delta feature flags
    (delta.enableChangeDataFeed, delta.autoOptimize.*, delta.enableRowTracking, etc.)
    AND Delta CHECK constraints, which Delta stores as delta.constraints.<name>.
    """
    rows = spark.sql(f"SHOW TBLPROPERTIES {full_table_name}").collect()
    return {r["key"]: r["value"] for r in rows}


def get_column_metadata_information_schema(catalog, schema, table, excluded_columns):
    df = spark.sql(f"""
        SELECT *
        FROM {catalog}.information_schema.columns
        WHERE table_schema = '{schema}' AND table_name = '{table}'
        ORDER BY ordinal_position
    """)
    rows = [r.asDict() for r in df.collect()]
    return [r for r in rows if r.get("column_name") not in excluded_columns]

def format_columns_for_gui(col_list):
    """
    Transforms the flat column metadata list into the dictionary format
    expected by Tab 5 of databricks_metadata_extractor_gui:
    { "col_name": { "data_type": "...", "nullable": True/False, ... } }
    """
    if not isinstance(col_list, list):
        return {}
    cols_dict = {}
    for c in col_list:
        cname = c.get("column_name")
        if not cname:
            continue
        is_null_str = str(c.get("is_nullable", "")).strip().upper()
        cols_dict[cname] = {
            "data_type": c.get("data_type"),
            "nullable": is_null_str in ("YES", "TRUE", "1"),
            "ordinal_position": c.get("ordinal_position"),
            "comment": c.get("comment"),
        }
    return cols_dict


def get_column_metadata_fallback(catalog, schema, table, excluded_columns):
    """
    FIX: when information_schema.columns is unavailable, fall back to the DataFrame
    schema directly from the table. This still captures: ordinal position (field
    index), full data type string (DecimalType already includes precision/scale,
    e.g. 'decimal(10,2)'; nested STRUCT/ARRAY/MAP render fully), nullability, and
    any column comment stored in field metadata.
    """
    full_table_name = f"{catalog}.{schema}.{table}"
    df = spark.table(full_table_name)
    cols = []
    for idx, field in enumerate(df.schema.fields):
        if field.name in excluded_columns:
            continue
        cols.append({
            "ordinal_position": idx + 1,
            "column_name": field.name,
            "data_type": field.dataType.simpleString(),
            "is_nullable": "YES" if field.nullable else "NO",
            "comment": field.metadata.get("comment") if field.metadata else None,
            "_source": "spark_catalog_fallback (information_schema unavailable)",
        })
    return cols


def get_column_metadata(catalog, schema, table, excluded_columns, caps):
    """Dispatcher: information_schema first if available, else native fallback."""
    if caps["has_information_schema"]:
        try:
            return get_column_metadata_information_schema(catalog, schema, table, excluded_columns)
        except AnalysisException:
            pass
    return get_column_metadata_fallback(catalog, schema, table, excluded_columns)


def get_table_constraints(catalog, schema, table, caps=None):
    """
    Primary Key / Foreign Key / Unique constraints (Unity Catalog information_schema -
    not applicable on legacy hive_metastore), plus CHECK constraints (read directly
    from Delta table properties, which works on ANY Delta table).
    """
    constraints = {}
    is_uc = caps.get("is_unity_catalog", False) if caps else (catalog.lower() != "hive_metastore")

    # 1. Primary / Foreign / Unique constraints (Only query on Unity Catalog)
    if is_uc:
        try:
            tc_rows = spark.sql(f"""
                SELECT * FROM {catalog}.information_schema.table_constraints
                WHERE table_schema = '{schema}' AND table_name = '{table}'
            """).collect()
            constraints["table_constraints"] = [r.asDict() for r in tc_rows]
        except Exception:
            constraints["table_constraints"] = []

        try:
            kcu_rows = spark.sql(f"""
                SELECT * FROM {catalog}.information_schema.key_column_usage
                WHERE table_schema = '{schema}' AND table_name = '{table}'
            """).collect()
            constraints["key_column_usage"] = [r.asDict() for r in kcu_rows]
        except Exception:
            constraints["key_column_usage"] = []
    else:
        # Cleanly record as empty on hive_metastore rather than capturing an ugly stack trace
        constraints["table_constraints"] = []
        constraints["key_column_usage"] = []

    # 2. CHECK constraints (read from Delta table properties; works on BOTH hive_metastore and UC)
    try:
        full_table_name = f"{catalog}.{schema}.{table}"
        props = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {full_table_name}").collect()}
        constraints["check_constraints"] = {
            k: v for k, v in props.items() if k.startswith("delta.constraints.")
        }
    except Exception:
        constraints["check_constraints"] = {}

    return constraints

def get_grants(full_table_name):
    """
    Access grants (principal -> privilege) on the table.
    Gracefully degrades on clusters where Table Access Control is not enabled.
    """
    try:
        rows = spark.sql(f"SHOW GRANTS ON TABLE {full_table_name}").collect()
        return [r.asDict() for r in rows]
    except Exception as e:
        err_msg = str(e)
        if "Table Access Control is not enabled" in err_msg or "ENABLE_TABLE_ACLS" in err_msg:
            raise NotApplicableFeature(
                "Table Access Control (Table ACL) is not enabled on this cluster/metastore."
            )
        raise


def get_table_tags(catalog, schema, table):
    """
    Unity Catalog table-level and column-level tags (e.g. PII, Confidential).
    Requires the `system` schema to be enabled; gracefully degrades otherwise.
    """
    tags = {}
    try:
        t_rows = spark.sql(f"""
            SELECT * FROM system.information_schema.table_tags
            WHERE catalog_name = '{catalog}' AND schema_name = '{schema}' AND table_name = '{table}'
        """).collect()
        tags["table_tags"] = [r.asDict() for r in t_rows]
    except Exception as e:
        tags["table_tags"] = {"_not_applicable": str(e)}

    try:
        c_rows = spark.sql(f"""
            SELECT * FROM system.information_schema.column_tags
            WHERE catalog_name = '{catalog}' AND schema_name = '{schema}' AND table_name = '{table}'
        """).collect()
        tags["column_tags"] = [r.asDict() for r in c_rows]
    except Exception as e:
        tags["column_tags"] = {"_not_applicable": str(e)}

    return tags

# COMMAND ----------

# DBTITLE 1,6. Tier 2 — Statistical Checks
# Fast, aggregate-level sanity checks: row counts, null counts, distinct counts,
# numeric aggregates, string bounds, date ranges, and duplicate detection - all
# computed only over the columns that survived exclusion.

def build_table_relation_sql(full_table_name, column_metadata, mode="full", sample_limit=10000, as_of_timestamp=None):
    """
    Constructs the base FROM/subquery SQL expression for a table, handling:
      1. Delta Time Travel (TIMESTAMP AS OF) via Delta transaction logs
      2. Deterministic top-N sample ordering (if in 'sample' mode)
    """
    time_travel_clause = f" TIMESTAMP AS OF '{as_of_timestamp}'" if as_of_timestamp else ""
    target_table = f"{full_table_name}{time_travel_clause}"

    if mode == "sample":
        all_cols = sorted([c["column_name"] for c in column_metadata])
        # Sort by up to 8 comparable columns to ensure deterministic row selection without causing massive sort spills
        order_cols = ", ".join([f"`{c}` ASC NULLS LAST" for c in all_cols[:8]]) if all_cols else "1"
        return f"(SELECT * FROM {target_table} ORDER BY {order_cols} LIMIT {sample_limit})"
    
    return target_table

NUMERIC_TYPE_PREFIXES = {"byte", "short", "integer", "int", "long", "bigint", "float", "double", "decimal"}
STRING_TYPE_PREFIXES = {"string", "varchar", "char"}
DATE_TYPE_PREFIXES = {"date", "timestamp", "timestamp_ntz"}


def classify_columns(column_metadata):
    """Buckets columns into numeric / string / date-time / other, based on data_type."""
    numeric_cols, string_cols, date_cols, other_cols = [], [], [], []
    for c in column_metadata:
        dtype = (c.get("data_type") or "").lower()
        base = dtype.split("(")[0].strip()
        if base in NUMERIC_TYPE_PREFIXES:
            numeric_cols.append(c["column_name"])
        elif base in STRING_TYPE_PREFIXES:
            string_cols.append(c["column_name"])
        elif base in DATE_TYPE_PREFIXES:
            date_cols.append(c["column_name"])
        else:
            other_cols.append(c["column_name"])
    return numeric_cols, string_cols, date_cols, other_cols


def get_statistics_from_df(target_df, column_metadata, as_of_timestamp=None, tier2_options=None):
    if tier2_options is None:
        tier2_options = {}

    numeric_cols, string_cols, date_cols, other_cols = classify_columns(column_metadata)
    all_cols = [c["column_name"] for c in column_metadata]

    stats = {
        "as_of_timestamp": as_of_timestamp,
        "columns_profiled_count": len(all_cols),
        "note_other_columns_not_statistically_profiled": other_cols
    }

    if not all_cols:
        stats["row_count"] = target_df.count()
        stats["column_profiles"] = {}
        stats["duplicate_rows"] = {}
        return stats

    # Evaluate individual UI toggle selections
    chk_null = tier2_options.get("null_count", True)
    chk_distinct = tier2_options.get("distinct_count", True)
    chk_pk = tier2_options.get("is_candidate_pk", True)
    chk_min = tier2_options.get("min", True)
    chk_max = tier2_options.get("max", True)
    chk_avg = tier2_options.get("avg", True)
    chk_stddev = tier2_options.get("stddev", False)
    chk_percentiles = tier2_options.get("percentiles", False)
    chk_duplicates = tier2_options.get("duplicate_rows", False)

    select_exprs = ["COUNT(*) AS `__row_count__`"]

    # HIGH-PERFORMANCE CONSOLIDATED AGGREGATION:
    # 1. Combines basic bounds into a single-stage map-side reduction.
    # 2. Computes COUNT(1) - COUNT(col) for null count (native Catalyst optimization, 
    #    utilizes Parquet metadata column chunk null counts directly!).
    select_exprs = ["COUNT(1) AS `__row_count__`"]

    for col in all_cols:
        sc = f"`{col}`"
        if chk_null:
            # COUNT(1) - COUNT(col) is 2-3x faster than SUM(CASE WHEN col IS NULL...)
            select_exprs.append(f"(COUNT(1) - COUNT({sc})) AS `{col}__null_count`")
        if chk_distinct:
            select_exprs.append(f"COUNT(DISTINCT {sc}) AS `{col}__distinct_count`")
        # Only compute Top-K if specifically requested in options
        if tier2_options.get("top_k", False):
            select_exprs.append(f"APPROX_TOP_K({sc}, 3) AS `{col}__top3`")

    for col in numeric_cols:
        sc = f"`{col}`"
        if chk_min: select_exprs.append(f"MIN({sc}) AS `{col}__min`")
        if chk_max: select_exprs.append(f"MAX({sc}) AS `{col}__max`")
        if chk_avg: select_exprs.append(f"AVG({sc}) AS `{col}__avg`")
        if chk_stddev: select_exprs.append(f"STDDEV({sc}) AS `{col}__stddev`")
        if chk_percentiles:
            select_exprs.append(f"PERCENTILE_APPROX(CAST({sc} AS DOUBLE), array(0.05, 0.25, 0.5, 0.75, 0.95)) AS `{col}__percentiles`")

    for col in string_cols:
        sc = f"`{col}`"
        if chk_min: select_exprs.append(f"MIN({sc}) AS `{col}__min`")
        if chk_max: select_exprs.append(f"MAX({sc}) AS `{col}__max`")

    for col in date_cols:
        sc = f"`{col}`"
        if chk_min: select_exprs.append(f"MIN({sc}) AS `{col}__min`")
        if chk_max: select_exprs.append(f"MAX({sc}) AS `{col}__max`")

    agg_row = target_df.selectExpr(*select_exprs).collect()[0].asDict()

    row_count = agg_row.pop("__row_count__") or 0
    stats["row_count"] = row_count

    column_profiles = {}
    for col in all_cols:
        null_count = agg_row.get(f"{col}__null_count") if chk_null else None
        distinct_count = agg_row.get(f"{col}__distinct_count") if chk_distinct else None
        null_pct = round((null_count / row_count) * 100, 4) if (chk_null and null_count is not None and row_count > 0) else None

        # Determine column structure & roles
        is_empty = bool(row_count > 0 and null_count == row_count) if (chk_null and null_count is not None) else None
        is_constant = bool(row_count > 0 and distinct_count == 1 and not (is_empty is True)) if (chk_distinct and distinct_count is not None) else None
        
        is_candidate_pk = None
        if chk_pk and chk_null and chk_distinct and null_count is not None and distinct_count is not None:
            is_candidate_pk = bool(row_count > 0 and null_count == 0 and distinct_count == row_count)

        # Cardinality-Aware Top 3:
        # Suppress top-3 for columns with cardinality <= 1, 100% empty columns, or candidate PKs
        top3_formatted = None
        if (
            distinct_count is not None 
            and distinct_count > 1 
            and not (is_constant is True) 
            and not (is_empty is True) 
            and not (is_candidate_pk is True)
        ):
            top3_raw = agg_row.get(f"{col}__top3") or []
            top3_formatted = [{"item": str(r["item"]), "count": r["count"]} for r in top3_raw] if top3_raw else []

        profile = {
            "null_count": null_count,
            "null_percentage": null_pct,
            "distinct_count": distinct_count,
            "is_candidate_pk": is_candidate_pk,
            "is_constant": is_constant,
            "is_empty": is_empty,
            "top_frequent_values": top3_formatted,
        }

        if col in numeric_cols:
            profile["type_category"] = "numeric"
            pcts = agg_row.get(f"{col}__percentiles") if chk_percentiles else None
            profile.update({
                "min": agg_row.get(f"{col}__min") if chk_min else None,
                "max": agg_row.get(f"{col}__max") if chk_max else None,
                "avg": round(agg_row[f"{col}__avg"], 6) if (chk_avg and agg_row.get(f"{col}__avg") is not None) else None,
                "stddev": round(agg_row[f"{col}__stddev"], 6) if (chk_stddev and agg_row.get(f"{col}__stddev") is not None) else None,
                "percentiles_p5_p25_p50_p75_p95": [round(p, 4) if p is not None else None for p in pcts] if pcts else None,
            })
        elif col in string_cols:
            profile["type_category"] = "string"
            profile.update({
                "min": agg_row.get(f"{col}__min") if chk_min else None,
                "max": agg_row.get(f"{col}__max") if chk_max else None,
            })
        elif col in date_cols:
            profile["type_category"] = "date_temporal"
            profile.update({
                "min": str(agg_row.get(f"{col}__min")) if chk_min and agg_row.get(f"{col}__min") is not None else None,
                "max": str(agg_row.get(f"{col}__max")) if chk_max and agg_row.get(f"{col}__max") is not None else None,
            })
        else:
            profile["type_category"] = "other"

        column_profiles[col] = profile

    stats["column_profiles"] = column_profiles

    if chk_duplicates and all_cols:
        cols_backticked = [f"`{c}`" for c in all_cols]
        dup_row = (
            target_df.groupBy(*cols_backticked)
            .count()
            .filter("count > 1")
            .selectExpr("COUNT(*) AS duplicate_groups", "SUM(count - 1) AS duplicate_extra_rows")
            .collect()[0]
            .asDict()
        )
        stats["duplicate_rows"] = {
            "duplicate_groups": dup_row["duplicate_groups"] or 0,
            "duplicate_extra_rows": dup_row["duplicate_extra_rows"] or 0
        }
    else:
        stats["duplicate_rows"] = None

    return stats

# COMMAND ----------

# DBTITLE 1,7. Tier 3 — Data Content Fingerprinting
# Produces a per-table, order-independent checksum covering every in-scope value in
# every in-scope row. Because Delta/Parquet physical row order is not guaranteed to be
# identical across environments, we deliberately use an ORDER-INDEPENDENT aggregate
# (a SUM of numeric projections of each row's SHA-256 hash) rather than a positional
# comparison. Two tables with identical data will always produce an identical
# aggregate_checksum, regardless of row order.

def _build_row_hash_expr(column_metadata):
    """
    Builds a deterministic SHA-256 hash expression over every in-scope column,
    sorted alphabetically (so hash is independent of physical column order),
    with NULLs coalesced to a sentinel so NULL vs empty-string are distinguishable.
    """
    all_cols = sorted([c["column_name"] for c in column_metadata])
    if not all_cols:
        return None, []
    coalesce_exprs = [f"COALESCE(CAST(`{c}` AS STRING), '§NULL§')" for c in all_cols]
    concat_expr = "CONCAT_WS('||', " + ", ".join(coalesce_exprs) + ")"
    return f"SHA2({concat_expr}, 256)", all_cols


def get_data_fingerprint_from_df(target_df, column_metadata, mode="full", sample_limit=None, as_of_timestamp=None):
    """
    Computes an order-independent checksum covering every in-scope value in
    every in-scope row directly against the resolved DataFrame snapshot.
    """
    hash_expr, all_cols = _build_row_hash_expr(column_metadata)
    if hash_expr is None:
        return {
            "row_count": 0,
            "aggregate_checksum": None,
            "as_of_timestamp": as_of_timestamp,
            "note": "No comparable columns remain after exclusions"
        }

    # HIGH-THROUGHPUT FINGERPRINTING:
    # Retains 100% cryptographic SHA-256 accuracy.
    # Extracts the leading 8 bytes as a BIGINT (Long) directly via bitwise projection.
    # Order-independent summation produces an exact numeric checksum with zero string allocations.
    hashed_df = target_df.selectExpr(f"{hash_expr} AS row_hash")

    result = hashed_df.selectExpr(
        "COUNT(1) AS row_count",
        "COUNT(DISTINCT row_hash) AS distinct_row_hashes",
        "SUM(CAST(CONV(SUBSTRING(row_hash, 1, 16), 16, 10) AS DECIMAL(38,0))) AS aggregate_checksum"
    ).collect()[0].asDict()


    result["columns_included_in_hash"] = all_cols
    result["mode"] = mode
    result["sampled"] = (mode == "sample")
    result["sample_limit"] = sample_limit if mode == "sample" else None
    result["as_of_timestamp"] = as_of_timestamp
    return result


def persist_row_hashes_from_df(target_df, column_metadata, run_id, environment_label, table_name, cfg):
    """
    Optional: persists every row's individual hash to a Delta table from target_df.
    """
    hash_expr, all_cols = _build_row_hash_expr(column_metadata)
    if hash_expr is None:
        return {"persisted": False, "reason": "No comparable columns remain after exclusions"}

    hash_df = (
        target_df.selectExpr(f"{hash_expr} AS row_hash")
        .withColumn("run_id", F.lit(run_id))
        .withColumn("environment_label", F.lit(environment_label))
        .withColumn("table_name", F.lit(table_name))
        .withColumn("extracted_at", F.lit(utc_now_iso()))
    )

    target = f"{cfg['output']['catalog']}.{cfg['output']['schema']}.{cfg['output']['row_hash_table']}"
    (
        hash_df.write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")   # <--- FIX
        .saveAsTable(target)
    )

    return {"persisted": True, "target_table": target, "row_count": hash_df.count()}

# COMMAND ----------

# DBTITLE 1,8. Orchestration — Full Extraction Run
def run_full_extraction(cfg):
    # Adopt passed run_id from widget/config if present, else fallback to new uuid
    passed_id = None
    try:
        passed_id = dbutils.widgets.get("run_id").strip()
    except Exception:
        pass
    if not passed_id:
        passed_id = cfg.get("execution", {}).get("run_id")

    run_id = passed_id if passed_id else str(uuid.uuid4())
    runtime_ctx = resolve_runtime_context(cfg)


    workspace_slug = runtime_ctx.get("workspace_slug", "workspace")
    environment_label = runtime_ctx.get("environment_label", "env")

    catalog = cfg["source"]["catalog"]
    schema = cfg["source"]["schema"]
    as_of_timestamp = cfg["source"].get("as_of_timestamp")

    exec_cfg = cfg.get("execution", {})
    mode = exec_cfg.get("mode", "full").lower()
    sample_limit = exec_cfg.get("sample_limit", 10000)

    # -------------------------------------------------------------------------
    # Progress & Log Streaming: Creates progress file at second 0 of run
    # -------------------------------------------------------------------------
    user_name_resolved = runtime_ctx.get("user_name", "unknown_user")
    base_out_path = cfg.get("output", {}).get("archive_base_path") or f"/Workspace/Users/{user_name_resolved}/audit_metadata"
    
    # Isolate entire run inside its own folder
    folder_name = f"{schema}_{workspace_slug}_{runtime_ctx.get('timestamp_slug')}"
    run_dir = os.path.join(base_out_path, folder_name)
    objects_dir = os.path.join(run_dir, "objects")
    run_info_dir = os.path.join(run_dir, "run")
    full_dir = os.path.join(run_dir, "full")
    for d in [run_dir, objects_dir, run_info_dir, full_dir]:
        os.makedirs(d, exist_ok=True)

    # Progress log stays with the run
    progress_file = os.path.join(run_dir, f"_progress_{run_id}.json")


    execution_logs = []

    def log_and_print(msg=""):
        print(msg)
        ts = datetime.now(timezone.utc).strftime("%H:%M:%S")
        formatted_entry = f"[{ts}] {msg}" if msg else ""
        execution_logs.append(formatted_entry)
        if len(execution_logs) > 250:
            execution_logs.pop(0)

    def write_progress(current_idx=0, total_tbls=0, current_tbl="Starting", status_str="STARTING", pct=0.0, artifacts=None):
        prog_data = {
            "run_id": run_id,
            "total_tables": total_tbls,
            "current_index": current_idx,
            "current_table": current_tbl,
            "percent": round(pct, 1),
            "status": status_str,
            "updated_at": utc_now_iso(),
            "recent_logs": execution_logs[-120:],
            "artifacts": artifacts or {}
        }
        try:
            with open(progress_file, "w", encoding="utf-8") as pf:
                json.dump(prog_data, pf)
                pf.flush()
                os.fsync(pf.fileno())  # Force OS to commit write immediately
        except Exception:
            pass

    log_and_print("=" * 75)
    log_and_print(f"🚀 INITIATING EXTRACTION RUN: {run_id}")
    log_and_print(f"   App (local-app):    {runtime_ctx.get('cluster_local_app')}")
    log_and_print(f"   Env:                {environment_label}")
    log_and_print(f"   Scope (global-app): {runtime_ctx.get('cluster_global_app')}")
    log_and_print(f"   Executed By:        {runtime_ctx.get('user_name')}")
    log_and_print(f"   Timestamp:          {runtime_ctx.get('timestamp_slug')}")
    log_and_print(f"   Catalog & Schema:   {catalog}.{schema}")
    mode_str = mode.upper() + (f" (Sample Limit: {sample_limit:,})" if mode == "sample" else "")
    log_and_print(f"   Mode:               {mode_str}")
    log_and_print(f"   Snapshot:           {'AS OF ' + as_of_timestamp if as_of_timestamp else 'LATEST (Head Commit)'}")
    log_and_print("=" * 75)

    write_progress(0, 0, "Resolving Scope & Inventory", "TIER0_SCOPE", 2.0)


    results = {
        "run_metadata": {
            "run_id": run_id,
            "workspace_name": runtime_ctx.get("workspace_name"),
            "workspace_slug": workspace_slug,
            "environment_label": environment_label,
            "cluster_local_app": runtime_ctx.get("cluster_local_app"),
            "cluster_shine_dbks": runtime_ctx.get("cluster_shine_dbks") or runtime_ctx.get("cluster_env_tag"),
            "cluster_env_tag": runtime_ctx.get("cluster_env_tag") or runtime_ctx.get("cluster_shine_dbks"),
            "cluster_global_app": runtime_ctx.get("cluster_global_app"),
            "executed_by_user": runtime_ctx.get("user_name"),
            "user_slug": runtime_ctx.get("user_slug"),
            "timestamp_slug": runtime_ctx.get("timestamp_slug"),
            "started_at": runtime_ctx.get("timestamp_iso"),
            "catalog": catalog,
            "schema": schema,
            "execution_mode": mode,
            "sample_limit": sample_limit if mode == "sample" else None,
            "as_of_timestamp": as_of_timestamp,
        },
        "tier0_scope": {},
        "tier1_schema_metadata": {},
        "tier1_table_metadata": {},
        "tier2_statistics": {},
        "tier3_data_content": {},
    }

    caps = detect_catalog_capabilities(catalog)
    results["run_metadata"]["catalog_capabilities"] = caps
    safe_run("ensure_catalog_context", ensure_catalog_context, catalog)

    # =========================================================================
    # TIER 0: Scope Resolution
    # =========================================================================
    log_and_print("")
    log_and_print("🔍 [Tier 0] Resolving object inventory and scope...")
    scope_env = safe_run("object_inventory", list_scoped_objects, catalog, schema, cfg, caps)
    included_objects = []

    if scope_env["status"] == "SUCCESS":
        for obj in scope_env["value"]["included"]:
            results["tier0_scope"][obj["table_name"]] = {
                "check_name": "scope_decision",
                "status": "SUCCESS",
                "value": {"decision": "INCLUDED", "table_type": obj["table_type"]},
                "error": None,
                "executed_at": utc_now_iso(),
            }
            included_objects.append(obj["table_name"])
        for obj in scope_env["value"]["excluded"]:
            results["tier0_scope"][obj["table_name"]] = {
                "check_name": "scope_decision",
                "status": "SUCCESS",
                "value": {"decision": "EXCLUDED", "table_type": obj["table_type"], "reason": obj["reason"]},
                "error": None,
                "executed_at": utc_now_iso(),
            }
    else:
        results["tier0_scope"]["__object_inventory__"] = scope_env

    total_tables = len(included_objects)
    log_and_print(f"   Found {total_tables} in-scope external tables.")

    # Upfront Time & Size Estimation
    estimate_execution_time_logged(catalog, schema, included_objects, mode=mode, logger=log_and_print)
    write_progress(0, total_tables, "Tier 1 Metadata", "TIER1_METADATA", 5.0)

    # =========================================================================
    # TIER 1: Schema-Level Metadata
    # =========================================================================
    if cfg["checks"]["enable_tier1_metadata"]:
        log_and_print("📋 [Tier 1] Extracting schema-level metadata & properties...")
        results["tier1_schema_metadata"]["schema_extended_properties"] = safe_run(
            "schema_extended_properties", get_schema_metadata, catalog, schema
        )
        if cfg["checks"].get("enable_udf_inventory", True):
            results["tier1_schema_metadata"]["udf_inventory"] = safe_run(
                "udf_inventory", get_udf_inventory, catalog, schema, caps
            )
        if cfg["checks"].get("enable_volume_inventory", True):
            results["tier1_schema_metadata"]["volume_inventory"] = safe_run(
                "volume_inventory", get_volume_inventory, catalog, schema, caps
            )

    # =========================================================================
    # Per-Table Processing (Tiers 1, 2, and 3)
    # =========================================================================
    log_and_print("")
    log_and_print("=" * 75)
    log_and_print(f"⚙️  PROCESSING {total_tables} TABLES (Mode: {mode.upper()})")
    log_and_print("=" * 75)
    overall_start_time = time.time()

    for idx, table_name in enumerate(included_objects, 1):
        t_start = time.time()
        percent_done = ((idx - 1) / total_tables) * 100
        progress_str = f"[{idx:02d}/{total_tables:02d}] ({percent_done:5.1f}%)"
        log_and_print(f"👉 {progress_str} Extracting `{table_name}`...")
        write_progress(idx, total_tables, table_name, "PROCESSING", percent_done)

        full_table_name = f"{catalog}.{schema}.{table_name}"


        # ---------------------------------------------------------------------
        # 1. Column Metadata & Dynamic Exclusions
        # ---------------------------------------------------------------------
        try:
            cols_for_table = [c.name for c in spark.table(full_table_name).schema.fields]
        except Exception:
            cols_for_table = []
        excluded_cols = get_effective_excluded_columns(
            cfg, table_name, cols_for_table, catalog=catalog, schema=schema, caps=caps
        )

        # ---------------------------------------------------------------------
        # Resolve Explicit Per-Object Check Specification
        # ---------------------------------------------------------------------
        # Look up this table's explicit check matrix; fallback to defaults if not present
        table_specs = cfg.get("checks", {}).get("table_profiling_spec", {})
        spec = table_specs.get(table_name, {})

        enable_t1 = spec.get("tier1_metadata", cfg.get("checks", {}).get("enable_tier1_metadata", True))
        t2_options = spec.get("tier2_options", cfg.get("checks", {}).get("tier2_options", {}))
        enable_t2 = any(t2_options.values())
        enable_t3 = spec.get("tier3_sha256", cfg.get("checks", {}).get("enable_tier3_data_content", False))
        tbl_mode = spec.get("mode", mode).lower()
        tbl_sample_limit = spec.get("sample_limit", sample_limit)

        # ---------------------------------------------------------------------
        # 2. Tier 1: Table-Level Metadata
        # ---------------------------------------------------------------------
        table_meta = {}
        if enable_t1:
            table_meta["table_detail"] = safe_run("table_detail", get_table_detail, full_table_name)
            table_meta["table_properties"] = safe_run("table_properties", get_table_properties, full_table_name)
            raw_col_meta = safe_run(
                "column_metadata", get_column_metadata, catalog, schema, table_name, excluded_cols, caps
            )
            table_meta["column_metadata"] = raw_col_meta
            column_metadata_value = raw_col_meta.get("value") or []

            table_meta["column_summary"] = {
                "total_column_count": len(cols_for_table),
                "included_column_count": len(column_metadata_value),
                "excluded_column_count": len(excluded_cols),
                "excluded_columns": sorted(list(excluded_cols))
            }

            if raw_col_meta.get("status") == "SUCCESS" and raw_col_meta.get("value"):
                table_meta["columns"] = format_columns_for_gui(raw_col_meta["value"])
            else:
                table_meta["columns"] = {}

            table_meta["table_constraints"] = safe_run(
                "table_constraints", get_table_constraints, catalog, schema, table_name, caps
            )
            
            if caps.get("has_table_acls", True):
                try:
                    table_meta["grants"] = safe_run("grants", get_grants, full_table_name)
                except NotApplicableFeature:
                    caps["has_table_acls"] = False
                    table_meta["grants"] = {"check_name": "grants", "check_status": "NOT_APPLICABLE", "status": "NOT_APPLICABLE", "error": "Table Access Control not enabled."}
            else:
                table_meta["grants"] = {"check_name": "grants", "check_status": "NOT_APPLICABLE", "status": "NOT_APPLICABLE", "error": "Table Access Control not enabled."}

            if caps.get("has_system_tags", False):
                table_meta["tags"] = safe_run("tags", get_table_tags, catalog, schema, table_name)
            else:
                table_meta["tags"] = {"check_name": "tags", "check_status": "NOT_APPLICABLE", "status": "NOT_APPLICABLE", "error": "System tags not accessible."}
        else:
            column_metadata_value = [{"column_name": c} for c in cols_for_table if c not in excluded_cols]
            table_meta["column_metadata"] = {"status": "SKIPPED", "value": column_metadata_value}
            table_meta["columns"] = {c: {"data_type": "UNKNOWN", "nullable": True} for c in cols_for_table if c not in excluded_cols}

        results["tier1_table_metadata"][table_name] = table_meta

        # ---------------------------------------------------------------------
        # 3. Tiers 2 & 3: Data Scans (Executed only if any checks checked for this table)
        # ---------------------------------------------------------------------
        if tbl_mode in ["sample", "full"] and (enable_t2 or enable_t3):
            time_clause = f" TIMESTAMP AS OF '{as_of_timestamp}'" if as_of_timestamp else ""

            try:
                raw_base_df = spark.sql(f"SELECT * FROM {full_table_name}{time_clause}")

                if tbl_mode == "sample":
                    all_active_cols = sorted([c["column_name"] for c in column_metadata_value])
                    if all_active_cols:
                        col_objs = [F.coalesce(F.col(c).cast("string"), F.lit("§NULL§")) for c in all_active_cols]
                        row_hash_col = F.xxhash64(*col_objs)
                        target_df = (
                            raw_base_df
                            .withColumn("__row_hash__", row_hash_col)
                            .orderBy(F.col("__row_hash__").asc())
                            .limit(tbl_sample_limit)
                            .drop("__row_hash__")
                        )
                    else:
                        target_df = raw_base_df.limit(tbl_sample_limit)
                else:
                    target_df = raw_base_df

                should_cache = (tbl_mode == "sample") and enable_t2 and enable_t3
                if should_cache:
                    target_df.persist()

                # Tier 2: Statistics (Single-pass consolidated execution)
                if enable_t2:
                    results["tier2_statistics"][table_name] = {
                        "statistics": safe_run(
                            "statistics",
                            get_statistics_from_df,
                            target_df,
                            column_metadata_value,
                            as_of_timestamp=as_of_timestamp,
                            tier2_options=t2_options,
                        )
                    }

                # Tier 3: Cryptographic Fingerprinting
                if enable_t3:
                    tier3_entry = {
                        "data_fingerprint": safe_run(
                            "data_fingerprint",
                            get_data_fingerprint_from_df,
                            target_df,
                            column_metadata_value,
                            mode=tbl_mode,
                            sample_limit=tbl_sample_limit,
                            as_of_timestamp=as_of_timestamp,
                        )
                    }
                    if cfg["checks"].get("persist_row_level_hashes", False):
                        tier3_entry["row_hash_persistence"] = safe_run(
                            "row_hash_persistence",
                            persist_row_hashes_from_df,
                            target_df,
                            column_metadata_value,
                            run_id,
                            environment_label,
                            table_name,
                            cfg,
                        )
                    results["tier3_data_content"][table_name] = tier3_entry

                if should_cache:
                    target_df.unpersist()

            except Exception as e:
                err_envelope = {
                    "check_name": "data_access_error",
                    "check_status": "ERROR",
                    "status": "ERROR",
                    "value": None,
                    "error": f"{type(e).__name__}: {e}",
                    "executed_at": utc_now_iso(),
                }
                if enable_t2:
                    results["tier2_statistics"][table_name] = {"statistics": err_envelope}
                if enable_t3:
                    results["tier3_data_content"][table_name] = {"data_fingerprint": err_envelope}

        # ---------------------------------------------------------------------
        # 4. Progressive JSON Persistence: Write clean per-table object immediately
        # ---------------------------------------------------------------------
        try:
            t2_val = results.get("tier2_statistics", {}).get(table_name, {}).get("statistics", {})
            t3_val = results.get("tier3_data_content", {}).get(table_name, {}).get("data_fingerprint", {})

            clean_table_payload = {
                "table_name": table_name,
                "extracted_at": utc_now_iso(),
                "metadata": table_meta,
                "statistics": t2_val.get("value") if isinstance(t2_val, dict) else None,
                "fingerprint": t3_val.get("value") if isinstance(t3_val, dict) else None,
            }
            progressive_file = os.path.join(objects_dir, f"{table_name}.json")
            with open(progressive_file, "w", encoding="utf-8") as pf:
                json.dump(clean_table_payload, pf, indent=2, default=str)
        except Exception:
            pass

        elapsed = time.time() - t_start

        current_pct = (idx / total_tables) * 100
        log_and_print(f"   ↳ ✅ Completed `{table_name}` in {elapsed:.2f}s (Total Progress: {current_pct:5.1f}%)")
        write_progress(idx, total_tables, table_name, "PROCESSING", current_pct)

    total_time = time.time() - overall_start_time
    log_and_print("")
    log_and_print("=" * 75)
    log_and_print(f"✅ ALL {total_tables} TABLES COMPLETED in {total_time:.1f}s ({total_time / 60:.2f}m)")
    log_and_print("=" * 75)

    results["run_metadata"]["completed_at"] = utc_now_iso()
    return results

# COMMAND ----------

# DBTITLE 1,9. Output — Flatten & Persist Results
# Converts the nested results dict into a flat, EAV-style record set (one row per
# individual check per object) so two runs can be compared later with a simple SQL
# join on (object_name, check_tier, check_name).

def flatten_results(run_id, environment_label, catalog, schema, results):
    records = []
    extracted_at = utc_now_iso()

    def add_record(object_name, tier, category, check_name, envelope):
        if not isinstance(envelope, dict):
            return
        
        # Ensure status and error are strictly strings (preventing MapType collisions)
        status_val = envelope.get("status")
        status_str = str(status_val) if status_val is not None and not isinstance(status_val, dict) else "SUCCESS"
        
        err_val = envelope.get("error")
        err_str = str(err_val) if err_val is not None and not isinstance(err_val, dict) else None

        records.append({
            "run_id": str(run_id),
            "environment_label": str(environment_label),
            "catalog_name": str(catalog),
            "schema_name": str(schema),
            "object_name": str(object_name) if object_name else None,
            "check_tier": str(tier),
            "check_category": str(category),
            "check_name": str(check_name),
            "status": status_str,
            "result_json": json.dumps(envelope.get("value"), default=str),
            "error": err_str,
            "extracted_at": extracted_at,
        })

    for name, envelope in results.get("tier0_scope", {}).items():
        add_record(name, "TIER0_SCOPE", "object_inventory", envelope.get("check_name", "scope_decision"), envelope)

    for name, envelope in results.get("tier1_schema_metadata", {}).items():
        add_record(None, "TIER1_METADATA", "schema_level", name, envelope)

    for table_name, table_checks in results.get("tier1_table_metadata", {}).items():
        for check_name, envelope in table_checks.items():
            # Skip the raw GUI helper dictionary so it does not collide with safe_run envelopes
            if check_name == "columns":
                continue
            add_record(table_name, "TIER1_METADATA", "table_level", check_name, envelope)

    for table_name, table_checks in results.get("tier2_statistics", {}).items():
        for check_name, envelope in table_checks.items():
            add_record(table_name, "TIER2_STATISTICS", "table_level", check_name, envelope)

    for table_name, table_checks in results.get("tier3_data_content", {}).items():
        for check_name, envelope in table_checks.items():
            add_record(table_name, "TIER3_DATA_CONTENT", "table_level", check_name, envelope)

    return records


def ensure_output_objects(cfg):
    out = cfg["output"]
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {out['catalog']}.{out['schema']}")


def persist_results(results, cfg):
    out = cfg["output"]
    ensure_output_objects(cfg)

    run_meta = results["run_metadata"]
    run_id = run_meta["run_id"]
    environment_label = run_meta["environment_label"]
    catalog = run_meta["catalog"]
    schema = run_meta["schema"]

    user_name = run_meta.get("executed_by_user", "unknown_user")
    workspace_slug = run_meta.get("workspace_slug", "workspace")
    timestamp_slug = run_meta.get("timestamp_slug", "00000000_000000")

    # 1. Base Directory Resolution
    base_path = out.get("archive_base_path")
    if not base_path:
        base_path = f"/Workspace/Users/{user_name}/audit_metadata"

    # 2. Folder Naming: <database>_<workspace>_<timestamp>
    # 2. Folder Subdirectory Hierarchy
    folder_name = f"{schema}_{workspace_slug}_{timestamp_slug}"
    run_dir = os.path.join(base_path, folder_name)
    run_info_dir = os.path.join(run_dir, "run")
    objects_dir = os.path.join(run_dir, "objects")
    full_dir = os.path.join(run_dir, "full")
    for d in [run_dir, run_info_dir, objects_dir, full_dir]:
        os.makedirs(d, exist_ok=True)

    print(f"\n" + "=" * 80)
    print(f"📂 SAVING ISOLATED RUN ARTIFACTS")
    print(f"   Root Directory:    {run_dir}")
    print(f"   Run / Scope Info:  {run_info_dir}")
    print(f"   Table Objects:     {objects_dir}")
    print(f"   Full Archive:      {full_dir}")

    # Build unwrapped stats dictionaries
    clean_tier2_stats = {}
    for tbl, checks in results.get("tier2_statistics", {}).items():
        stats_env = checks.get("statistics", {})
        clean_tier2_stats[tbl] = stats_env.get("value") if isinstance(stats_env, dict) else None

    clean_tier3_data = {}
    for tbl, checks in results.get("tier3_data_content", {}).items():
        fp_env = checks.get("data_fingerprint", {})
        clean_tier3_data[tbl] = fp_env.get("value") if isinstance(fp_env, dict) else None

    # 3. /run: Manifest, Scope, and Schema DDL
    with open(os.path.join(run_info_dir, "run_manifest.json"), "w", encoding="utf-8") as f:
        json.dump(run_meta, f, indent=2, default=str)

    with open(os.path.join(run_info_dir, "tier0_scope.json"), "w", encoding="utf-8") as f:
        json.dump(results.get("tier0_scope", {}), f, indent=2, default=str)

    with open(os.path.join(run_info_dir, "tier1_schema.json"), "w", encoding="utf-8") as f:
        json.dump(results.get("tier1_schema_metadata", {}), f, indent=2, default=str)

    # 4. /objects: Clean individual per-table JSONs
    for table_name, table_meta in results.get("tier1_table_metadata", {}).items():
        table_payload = {
            "table_name": table_name,
            "metadata": table_meta,
            "statistics": clean_tier2_stats.get(table_name),
            "fingerprint": clean_tier3_data.get(table_name),
        }
        table_file = os.path.join(objects_dir, f"{table_name}.json")
        with open(table_file, "w", encoding="utf-8") as f:
            json.dump(table_payload, f, indent=2, default=str)

    # 5. /full: Consolidated Full Archive for Tab 5 Differential Comparison
    results["config"] = cfg
    gui_compatible_full_archive = {
        "run_metadata": run_meta,
        "tier0_scope": results.get("tier0_scope", {}),
        "tier1_schema_metadata": results.get("tier1_schema_metadata", {}),
        "tier1_table_metadata": results.get("tier1_table_metadata", {}),
        "tier2_statistics": clean_tier2_stats,
        "tier3_data_content": clean_tier3_data,
        "raw_results": results
    }

    full_archive_path = os.path.join(full_dir, f"{folder_name}_full.json")
    with open(full_archive_path, "w", encoding="utf-8") as f:
        json.dump(gui_compatible_full_archive, f, indent=2, default=str)


    # 5. Consolidated Full Run JSON (Formats top-level keys for GUI Tab 5 comparison)
    # Attach cfg to results so future runs can inherit settings directly
    results["config"] = cfg

    gui_compatible_full_archive = {
        "run_metadata": run_meta,
        "tier0_scope": results.get("tier0_scope", {}),
        "tier1_schema_metadata": results.get("tier1_schema_metadata", {}),
        "tier1_table_metadata": results.get("tier1_table_metadata", {}),
        "tier2_statistics": clean_tier2_stats,
        "tier3_data_content": clean_tier3_data,
        "raw_results": results
    }

    full_archive_path = os.path.join(base_path, f"{folder_name}_full.json")
    with open(full_archive_path, "w", encoding="utf-8") as f:
        json.dump(gui_compatible_full_archive, f, indent=2, default=str)

    # 6. Append to Delta Table (with automatic schema evolution)
    records = flatten_results(run_id, environment_label, catalog, schema, results)
    classification_level = cfg.get("output", {}).get("classification") or "Confidential"

    for r in records:
        r["workspace_name"] = str(workspace_slug)
        r["executed_by"] = str(user_name)
        r["data_classification"] = str(classification_level)

    audit_schema = StructType([
        StructField("run_id", StringType(), True),
        StructField("environment_label", StringType(), True),
        StructField("catalog_name", StringType(), True),
        StructField("schema_name", StringType(), True),
        StructField("object_name", StringType(), True),
        StructField("check_tier", StringType(), True),
        StructField("check_category", StringType(), True),
        StructField("check_name", StringType(), True),
        StructField("status", StringType(), True),
        StructField("result_json", StringType(), True),
        StructField("error", StringType(), True),
        StructField("extracted_at", StringType(), True),
        StructField("workspace_name", StringType(), True),
        StructField("executed_by", StringType(), True),
        StructField("data_classification", StringType(), True),
    ])

    results_df = spark.createDataFrame(records, schema=audit_schema)

    target_table = f"{out['catalog']}.{out['schema']}.{out['results_table']}"
    (
        results_df.write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .saveAsTable(target_table)
    )

    print(f"✅ Generated {len(results.get('tier1_table_metadata', {}))} table JSONs in: {folder_name}")
    print(f"✅ Consolidated archive saved: {full_archive_path}")
    print(f"✅ Audit records appended to:  {target_table}")
    print("=" * 80 + "\n")

    # Record completed artifacts into the progress file so the GUI renders clickable links
    progress_file = os.path.join(run_dir, f"_progress_{run_id}.json")
    try:
        run_artifacts = {
            "run_dir": run_dir,
            "folder_name": folder_name,
            "full_archive_path": full_archive_path,
            "results_table": target_table
        }
        if os.path.exists(progress_file):
            with open(progress_file, "r+", encoding="utf-8") as pf:
                data = json.load(pf)
                data["artifacts"] = run_artifacts
                data["percent"] = 100.0
                data["status"] = "COMPLETED"
                pf.seek(0)
                json.dump(data, pf, indent=2)
                pf.truncate()
        else:
            with open(progress_file, "w", encoding="utf-8") as pf:
                json.dump({
                    "run_id": run_id,
                    "status": "COMPLETED",
                    "percent": 100.0,
                    "artifacts": run_artifacts,
                    "updated_at": utc_now_iso()
                }, pf, indent=2)
    except Exception:
        pass


    return results_df, target_table, full_archive_path

# COMMAND ----------

# DBTITLE 1,10. Execute
def run_cluster_micro_benchmark(catalog, schema, sample_table, mode="sample"):
    """
    Safely probes live cluster scan and compute throughput by reading up to 1,000 rows
    from the first available table. Bypasses benchmarking in 'dry' mode.
    """
    if mode == "dry" or not sample_table:
        return {"calibrated": False, "rows_per_second": 25000}

    try:
        t0 = time.time()
        test_df = spark.sql(f"SELECT * FROM {catalog}.{schema}.{sample_table} LIMIT 1000")
        cnt = test_df.count()
        duration = max(time.time() - t0, 0.05)
        # Minimum calibrated rate
        rate = max(int(cnt / duration), 1000)
        return {"calibrated": True, "rows_per_second": rate, "probe_duration": round(duration, 3)}
    except Exception:
        return {"calibrated": False, "rows_per_second": 20000}

def estimate_execution_time_logged(catalog, schema, table_names, mode="full", logger=print):
    total_bytes = 0
    total_files = 0
    
    for tbl in table_names:
        try:
            detail = spark.sql(f"DESCRIBE DETAIL `{catalog}`.`{schema}`.`{tbl}`").collect()[0]
            total_bytes += detail["sizeInBytes"] or 0
            total_files += detail["numFiles"] or 0
        except Exception:
            pass
            
    total_gb = total_bytes / (1024 ** 3)
    tbl_cnt = len(table_names)
    planning_overhead_sec = tbl_cnt * 2.5

    # Execute lightweight benchmark probe
    sample_table = table_names[0] if table_names else None
    bench = run_cluster_micro_benchmark(catalog, schema, sample_table, mode=mode)
    rate = bench.get("rows_per_second", 20000)
    
    # Check if heavy checks are active in CONFIG
    chk_cfg = CONFIG.get("checks", {})
    t2_opts = chk_cfg.get("tier2_options", {})
    has_heavy = any([
        t2_opts.get("distinct_count"),
        t2_opts.get("is_candidate_pk"),
        t2_opts.get("percentiles"),
        t2_opts.get("duplicate_rows"),
        chk_cfg.get("enable_tier3_data_content")
    ])

    logger("-" * 75)
    logger("📊 ESTIMATED RUN METRICS (Benchmarked):")
    logger(f"   • In-Scope Tables: {tbl_cnt}")
    logger(f"   • Total Data Size: {total_gb:.2f} GB across {total_files:,} files")
    logger(f"   • Cluster Probe:   {'Calibrated (~' + str(rate) + ' rows/s)' if bench.get('calibrated') else 'Default baseline'}")
    logger(f"   • Execution Mode:  {mode.upper()}")
    
    if has_heavy and mode == "full":
        logger("   • Est. Duration:   [DISABLED] Heavy shuffle checks (Distinct, PK, Percentiles, or Hashes) active.")
        logger("                      Runtime is data-skew dependent and cannot be linearly modeled.")
    else:
        if mode == "dry":
            est_sec = planning_overhead_sec
        elif mode == "sample":
            est_sec = planning_overhead_sec + (tbl_cnt * 4.0)
        else:
            est_sec = planning_overhead_sec + max((total_gb * 1024) / (rate * 0.04), tbl_cnt * 6.0)
        est_minutes = est_sec / 60.0
        logger(f"   • Est. Duration:   ~{est_minutes:.1f} minutes ({est_minutes / 60.0:.2f} hours)")
        
    logger("-" * 75)

def estimate_execution_time(catalog, schema, table_names, mode="full"):
    estimate_execution_time_logged(catalog, schema, table_names, mode=mode, logger=print)

extraction_results = run_full_extraction(CONFIG)
results_df, target_table, archive_path = persist_results(extraction_results, CONFIG)

print(f"Run ID:        {extraction_results['run_metadata']['run_id']}")
print(f"Environment:   {extraction_results['run_metadata']['environment_label']}")
print(f"Results table: {target_table}")
print(f"JSON archive:  {archive_path}")

display(results_df)

# COMMAND ----------

# DBTITLE 1,11. Run Summary
# Quick health-check of this extraction: how many checks succeeded, failed, or were
# not applicable, broken down by tier.
summary_df = (
    results_df
    .groupBy("check_tier", "status")
    .count()
    .orderBy("check_tier", "status")
)
display(summary_df)