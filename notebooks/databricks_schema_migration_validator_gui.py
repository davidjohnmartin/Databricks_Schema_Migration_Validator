# Databricks notebook source
# Databricks notebook source
# =============================================================================
# DATABRICKS METADATA EXTRACTION & COMPARISON UTILITY — Interactive Notebook GUI
# =============================================================================

import os
import io
import time
import json
import html
import uuid
import base64
import requests
import pandas as pd
from datetime import datetime
from datetime import date
import ipywidgets as widgets
from IPython.display import display, HTML, clear_output
import zipfile

# -----------------------------------------------------------------------------
# 0. GLOBAL STATE & CONSTANTS
# -----------------------------------------------------------------------------
APP_STATE = {
    "current_job": {},
    "catalog_probed": False,
    "env_valid": False,
    "scope_valid": False,
    "policy_valid": True,
    "snapshots": {"a": None, "b": None},
    "last_comparison_dfs": {}
}

DEFAULT_NB_PROMPT = "-- Select or browse for Metadata Extractor Notebook --"
EXTRACTOR_PREFIX = "databricks_schema_migration_validator"
DEFAULT_STORAGE_SCHEMA = "schema_metadata_store"
DEFAULT_UNSELECTED_SCHEMA = "-- Select Target Schema --"

def auto_discover_extractor_notebook(host, token, user_name, current_nb_path=None):
    """Proactively searches for the extractor notebook in user and local workspaces."""
    candidates = []
    
    # 1. Candidate in the same folder as current notebook
    if current_nb_path and current_nb_path.startswith("/"):
        parent_dir = os.path.dirname(current_nb_path)
        candidates.append(f"{parent_dir}/databricks_schema_migration_validator")
        candidates.append(f"{parent_dir}/databricks_schema_migration_validator.py")

    # 2. Candidate in active user directory
    if user_name:
        candidates.append(f"/Workspace/Users/{user_name}/databricks_schema_migration_validator")
        candidates.append(f"/Workspace/Users/{user_name}/audit_metadata/databricks_schema_migration_validator")

    # 3. Candidate in Shared or Workspace root
    candidates.append("/Workspace/Shared/databricks_schema_migration_validator")

    # Probe filesystem/API
    for p in candidates:
        norm = normalize_path(p)
        if os.path.exists(norm) or os.path.exists(f"{norm}.py") or os.path.exists(f"{norm}.ipynb"):
            return p

    # Probe via workspace API if tokens available
    if host and token and user_name:
        user_dir = f"/Users/{user_name}"
        objs, _ = list_workspace_path(host, token, user_dir)
        for o in objs:
            name = os.path.basename(o.get("path", ""))
            if name.startswith(EXTRACTOR_PREFIX) and "gui" not in name.lower() and o.get("object_type") == "NOTEBOOK":
                return o.get("path")
                
    return DEFAULT_NB_PROMPT

# -----------------------------------------------------------------------------
# 1. CSS STYLING & ASSETS
# -----------------------------------------------------------------------------
DATABRICKS_SVG_LINK = """
<a href="https://github.com/davidjohnmartin/Databricks_Schema_Migration_Validator" target="_blank" title="Repository Home" style="text-decoration: none; display: inline-flex; align-items: center; margin-right: 14px;">
    <svg height="28" viewBox="0 0 185 32" fill="none" xmlns="http://www.w3.org/2000/svg" style="vertical-align: middle;">
        <path d="M1.26 18.91L16 27.2L30.03 19.31V22.42L16 30.31L1.26 22.02V18.91ZM1.26 13.09L16 21.38L30.03 13.49V16.6L16 24.49L1.26 16.2V13.09ZM16 1.69L30.03 9.58V12.69L16 20.58L1.26 12.29V9.18L16 1.69Z" fill="#FF3621"/>
        <text x="38" y="23.5" fill="#1B3139" font-family="'DM Sans', 'Inter', -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif" font-size="24" font-weight="700" letter-spacing="-0.03em">databricks</text>
    </svg>
</a>
"""

CSS_BLOCK = """
body, .widget-html-content { font-family: -apple-system, 'Segoe UI', Roboto, Arial, sans-serif; }
.dbx-card { border:1px solid #e2e8f0; border-radius:10px; padding:18px 22px; margin:10px 0; background:#ffffff; box-shadow:0 1px 3px rgba(0,0,0,0.05); }
.dbx-card-disabled { opacity: 0.40; pointer-events: none; filter: grayscale(0.7); }
.dbx-tab-locked { opacity: 0.5; pointer-events: none; }
.dbx-badge { display:inline-block; padding:4px 12px; border-radius:14px; font-size:12px; font-weight:700; color:#fff; }
.req-star { color: #dc2626; font-weight: 900; margin-left: 2px; }
.req-pill { background: #fee2e2; color: #991b1b; border: 1px solid #f87171; font-size: 10px; font-weight: 800; padding: 1px 6px; border-radius: 4px; text-transform: uppercase; margin-left: 6px; }
.opt-pill { background: #f1f5f9; color: #64748b; border: 1px solid #cbd5e1; font-size: 10px; font-weight: 700; padding: 1px 6px; border-radius: 4px; text-transform: uppercase; margin-left: 6px; }
.badge-blue  { background:#2563eb; } .badge-green { background:#16a34a; }
.badge-amber { background:#d97706; } .badge-red   { background:#dc2626; }
.dbx-kpi { display:inline-block; min-width:160px; text-align:center; padding:12px 14px; margin:6px; border-radius:10px; background:#f8fafc; border:1px solid #e2e8f0; }
.dbx-kpi .value { font-size:22px; font-weight:800; color:#1e293b; }
.dbx-kpi .label { font-size:11px; color:#64748b; text-transform:uppercase; letter-spacing:.5px; }
.dbx-alert { padding:12px 16px; border-radius:8px; font-weight:600; margin:8px 0; }
.alert-green { background:#dcfce7; color:#166534; border:1px solid #86efac; }
.alert-amber { background:#fef3c7; color:#92400e; border:1px solid #fcd34d; }
.alert-red   { background:#fee2e2; color:#991b1b; border:1px solid #fca5a5; }
.alert-blue  { background:#dbeafe; color:#1e3a8a; border:1px solid #93c5fd; }
table.dbx-diff { width:100%; border-collapse:collapse; font-size:12px; margin-top:8px; }
table.dbx-diff th { background:#1e293b; color:#fff; padding:8px 10px; text-align:left; font-weight:600; }
table.dbx-diff td { padding:6px 10px; border-bottom:1px solid #eef0f3; vertical-align:top; }
tr.row-mismatch { background:#fef2f2; } tr.row-match { background:#ffffff; }
.dbx-section-title { margin:4px 0 10px 0; color:#1e293b; font-size: 15px; font-weight: 700; }
.step-banner { border-left: 4px solid #2563eb; padding-left: 12px; margin: 12px 0; }
.checklist-card { background:#f8fafc; border:1px solid #cbd5e1; border-radius:8px; padding:10px 14px; margin-bottom:10px; }
.checklist-grid { display: grid; grid-template-columns: repeat(2, minmax(280px, 1fr)); gap: 4px 16px; }
.checklist-item { margin:2px 0; font-size:12px; display:flex; align-items:center; gap:8px; }
.tier-desc { font-size: 11px; color: #475569; margin-top: 3px; line-height: 1.35; }
.tier-why { font-size: 11px; color: #1e40af; margin-top: 4px; font-style: italic; }
.tag-heavy { 
    background: #fef3c7; 
    color: #92400e; 
    border: 1px solid #fcd34d; 
    padding: 2px 7px; 
    border-radius: 4px; 
    font-weight: 700; 
    font-size: 10px; 
    white-space: nowrap !important; 
    display: inline-block !important;
    flex-shrink: 0;
    margin-left: 8px;
}
.header-container { display:flex; align-items:center; margin-bottom:12px; padding-bottom:10px; border-bottom:2px solid #e2e8f0; }
.btn-dl { display:inline-block; padding:6px 14px; background:#2563eb; color:white; border-radius:6px; text-decoration:none; font-weight:600; font-size:12px; margin-top:6px; }
.json-display {
    background: #0f172a;
    color: #f1f5f9;
    padding: 14px 18px;
    border-radius: 8px;
    font-family: 'SFMono-Regular', Consolas, 'Liberation Mono', Menlo, monospace;
    font-size: 12px;
    line-height: 1.45;
    overflow-x: auto;
    border: 1px solid #334155;
    max-height: 420px;
    white-space: pre;
    margin: 8px 0;
}
.terminal-window {
    background: #0f172a;
    color: #38bdf8;
    padding: 14px 18px;
    border-radius: 8px;
    font-family: 'SFMono-Regular', Consolas, 'Liberation Mono', Menlo, monospace;
    font-size: 11.5px;
    line-height: 1.55;
    height: 340px;
    max-height: 340px;
    overflow-y: scroll !important;
    overflow-x: auto;
    border: 1px solid #334155;
    margin-top: 6px;
    white-space: pre;
    box-shadow: inset 0 2px 6px rgba(0,0,0,0.4);
    scroll-behavior: smooth;
    overflow-anchor: auto;
}


.artifact-link-card {
    background: #f0fdf4;
    border: 1px solid #86efac;
    border-radius: 8px;
    padding: 12px 16px;
    margin-top: 10px;
}
.artifact-link {
    color: #15803d !important;
    font-weight: 700;
    text-decoration: underline !important;
    font-size: 13px;
    display: inline-flex;
    align-items: center;
    gap: 6px;
    margin: 4px 0;
}

/* --- Enhanced Differential Badges & KPI Dashboard --- */
.badge-pass { background: #16a34a; color: #ffffff; padding: 3px 9px; border-radius: 12px; font-weight: 700; font-size: 11px; display: inline-flex; align-items: center; gap: 4px; }
.badge-fail { background: #dc2626; color: #ffffff; padding: 3px 9px; border-radius: 12px; font-weight: 700; font-size: 11px; display: inline-flex; align-items: center; gap: 4px; }
.badge-omitted { background: #d97706; color: #ffffff; padding: 3px 9px; border-radius: 12px; font-weight: 700; font-size: 11px; display: inline-flex; align-items: center; gap: 4px; }
.badge-na { background: #64748b; color: #ffffff; padding: 3px 9px; border-radius: 12px; font-weight: 700; font-size: 11px; display: inline-flex; align-items: center; gap: 4px; }

.kpi-container { display: flex; gap: 12px; margin: 12px 0; flex-wrap: wrap; }
.kpi-box { flex: 1; min-width: 150px; background: #ffffff; border: 1px solid #e2e8f0; border-radius: 8px; padding: 12px 16px; text-align: center; box-shadow: 0 1px 2px rgba(0,0,0,0.05); }
.kpi-box .num { font-size: 24px; font-weight: 800; }
.kpi-box .lbl { font-size: 11px; text-transform: uppercase; font-weight: 600; color: #64748b; margin-top: 2px; }

.health-bar-container { background: #e2e8f0; border-radius: 8px; height: 18px; width: 100%; overflow: hidden; display: flex; margin: 10px 0 16px 0; }
.health-bar-pass { background: #16a34a; transition: width 0.4s ease; }
.health-bar-fail { background: #dc2626; transition: width 0.4s ease; }
.health-bar-omitted { background: #d97706; transition: width 0.4s ease; }

.config-compare-card { background: #f8fafc; border: 1px solid #cbd5e1; border-radius: 8px; padding: 12px 16px; margin: 10px 0; font-size: 12px; }
.config-compare-grid { display: grid; grid-template-columns: 1fr 1fr; gap: 16px; margin-top: 8px; }

table.dbx-diff th { position: sticky; top: 0; z-index: 10; background: #0f172a !important; font-size: 11.5px; }
table.dbx-diff td { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, monospace; font-size: 11.5px; vertical-align: middle; }
tr.row-mismatch { background: #fff1f2 !important; }
tr.row-omitted { background: #fffbeb !important; }
tr.row-match:hover, tr.row-mismatch:hover, tr.row-omitted:hover { filter: brightness(0.97); }
/* Explorer Tab Styles */
.explorer-meta-grid { display: grid; grid-template-columns: repeat(4, 1fr); gap: 10px; margin: 10px 0; }
.explorer-meta-box { background: #f8fafc; border: 1px solid #e2e8f0; border-radius: 6px; padding: 10px 12px; }
.explorer-meta-box .val { font-size: 15px; font-weight: 700; color: #1e293b; }
.explorer-meta-box .lbl { font-size: 11px; text-transform: uppercase; color: #64748b; font-weight: 600; margin-top: 2px; }
.prop-badge { background: #e0f2fe; color: #0369a1; padding: 2px 7px; border-radius: 4px; font-size: 11px; font-weight: 600; font-family: monospace; display: inline-block; margin: 2px; }

/* --- Baseline + Customize on Demand Styles --- */
.baseline-card { background: #f8fafc; border: 2px solid #e2e8f0; border-radius: 10px; padding: 14px 18px; margin: 10px 0; }
.baseline-btn-group { display: flex; gap: 8px; margin: 8px 0; flex-wrap: wrap; }
.tbl-card-item { background: #ffffff; border: 1px solid #e2e8f0; border-radius: 8px; padding: 10px 14px; margin: 6px 0; transition: box-shadow 0.2s; }
.tbl-card-item:hover { box-shadow: 0 2px 6px rgba(0,0,0,0.06); }
.tbl-card-header { display: flex; justify-content: space-between; align-items: center; }
.tbl-badge-base { background: #f1f5f9; color: #475569; border: 1px solid #cbd5e1; font-size: 11px; font-weight: 700; padding: 2px 8px; border-radius: 4px; }
.tbl-badge-custom { background: #dbeafe; color: #1e40af; border: 1px solid #93c5fd; font-size: 11px; font-weight: 700; padding: 2px 8px; border-radius: 4px; }
.tbl-custom-grid { display: grid; grid-template-columns: repeat(4, 1fr); gap: 6px 12px; margin-top: 10px; padding-top: 10px; border-top: 1px dashed #e2e8f0; }

/* High-Visibility Tooltip Badges (Reliable in Databricks Shadow-DOM) */
.info-badge {
    display: inline-flex !important;
    align-items: center !important;
    justify-content: center !important;
    background: #2563eb !important;
    color: #ffffff !important;
    border: 1px solid #1d4ed8 !important;
    border-radius: 50% !important;
    width: 18px !important;
    min-width: 18px !important;
    height: 18px !important;
    font-size: 11px !important;
    font-weight: 900 !important;
    font-family: Arial, sans-serif !important;
    cursor: help !important;
    margin-left: 6px !important;
    box-shadow: 0 1px 3px rgba(0,0,0,0.2) !important;
}
.info-badge:hover {
    background: #1d4ed8 !important;
    transform: scale(1.15);
}
"""

GLOBAL_CSS = widgets.HTML(f"<style>{CSS_BLOCK}</style>")

def alert_html(color, message):
    return f"<div class='dbx-alert alert-{color}'>{str(message)}</div>"

def kpi_card(value, label):
    return f"<div class='dbx-kpi'><div class='value'>{value}</div><div class='label'>{label}</div></div>"

# -----------------------------------------------------------------------------
# 2. SYSTEM & API HELPERS
# -----------------------------------------------------------------------------
def make_zip_download_button(files_dict, zip_filename, button_label):
    """
    files_dict: {"filename.csv": "csv_string_content", ...}
    Packages multiple CSVs into a zip in-memory and returns a data-URI download link.
    """
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for fname, content in files_dict.items():
            zf.writestr(fname, content)
    buf.seek(0)
    b64 = base64.b64encode(buf.read()).decode()
    return f"""<a class='btn-dl' download='{zip_filename}' href='data:application/zip;base64,{b64}'>{button_label}</a>"""
# =============================================================================
# TIER PANE BUILDER HELPER (Used by Extraction Policy & Profiling Tiers)
# =============================================================================
def build_tier_pane(title, desc_banner, items_dict, default_keys, heavy_keys=None):
    heavy_keys = heavy_keys or set()
    cbs = {}
    rows = []
    
    for key, (label, desc, why) in items_dict.items():
        is_heavy = key in heavy_keys
        tag_html = "<span class='tag-heavy'>⏱️ HEAVY RUNTIME</span>" if is_heavy else ""
        cb = widgets.Checkbox(
            value=(key in default_keys), 
            description=label, 
            indent=False, 
            layout=widgets.Layout(width="auto", flex="1 1 auto")
        )
        cbs[key] = cb
        
        top_header = widgets.HBox(
            [cb, widgets.HTML(tag_html)], 
            layout=widgets.Layout(justify_content="space-between", align_items="center", width="100%")
        )
        
        desc_box = widgets.HTML(f"""
            <div class='tier-desc'>{desc}</div>
            <div class='tier-why'><b>Why use:</b> {why}</div>
        """)
        
        row = widgets.VBox(
            [top_header, desc_box], 
            layout=widgets.Layout(
                margin="4px 6px", 
                padding="8px 12px", 
                border="1px solid #e2e8f0", 
                border_radius="6px", 
                width="460px",
                background="#fafafa"
            )
        )
        rows.append(row)
        
    btn_all = widgets.Button(description="Select All", layout=widgets.Layout(width="110px"))
    btn_none = widgets.Button(description="Clear All", layout=widgets.Layout(width="110px"))
    btn_all.on_click(lambda _: [setattr(cb, "value", True) for cb in cbs.values()])
    btn_none.on_click(lambda _: [setattr(cb, "value", False) for cb in cbs.values()])
    
    grid = widgets.GridBox(rows, layout=widgets.Layout(grid_template_columns="repeat(2, 520px)", gap="8px"))
    return cbs, widgets.VBox([
        widgets.HTML(f"<div style='margin-bottom:6px;'><b>{title}</b><br><small style='color:#64748b;'>{desc_banner}</small></div>"),
        widgets.HBox([btn_all, btn_none], layout=widgets.Layout(margin="4px 0 8px 0")),
        grid
    ])

def normalize_path(path):
    if not path: return path
    path = path.strip()
    return "/dbfs/" + path[len("dbfs:/"):] if path.startswith("dbfs:/") else path

def parse_list_field(text):
    if not text: return []
    items = text.replace(",", "\n").splitlines()
    return [i.strip() for i in items if i.strip()]

def safe_json_loads(text, default):
    if not text or not text.strip(): return default
    try: return json.loads(text)
    except Exception: return default

def api_request(host, token, endpoint, method="GET", payload=None, timeout=30):
    if not host or not token:
        return None, "Missing host or token."
    url = f"{host.rstrip('/')}{endpoint}"
    headers = {"Authorization": f"Bearer {token}"}
    try:
        if method.upper() == "GET":
            resp = requests.get(url, headers=headers, params=payload, timeout=timeout)
        else:
            resp = requests.post(url, headers=headers, json=payload, timeout=timeout)

        # Handle expired ephemeral Databricks session token
        if resp.status_code in (401, 403):
            refreshed_ctx = detect_this_workspace_context()
            new_token = refreshed_ctx.get("token")
            if new_token and new_token != token:
                headers["Authorization"] = f"Bearer {new_token}"
                if method.upper() == "GET":
                    resp = requests.get(url, headers=headers, params=payload, timeout=timeout)
                else:
                    resp = requests.post(url, headers=headers, json=payload, timeout=timeout)

        resp.raise_for_status()
        return resp.json(), None
    except Exception as e:
        return None, str(e)

def list_workspace_path(host, token, path):
    data, err = api_request(host, token, "/api/2.0/workspace/list", method="GET", payload={"path": path})
    if err: return [], err
    return data.get("objects", []), None

def submit_notebook_run(host, token, notebook_path, cluster_id, base_parameters, timeout_minutes=60):
    if not notebook_path or notebook_path == DEFAULT_NB_PROMPT:
        return None, "Select a valid Metadata Extractor Notebook Path."
    base_name = os.path.basename(notebook_path)
    if "gui" in base_name.lower():
        return None, "Selected notebook is a GUI interface, not an extractor."
    if not base_name.startswith(EXTRACTOR_PREFIX):
        return None, f"Notebook filename must start with '{EXTRACTOR_PREFIX}'."
        
    payload = {
        "run_name": f"metadata_extract_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}",
        "timeout_seconds": int(timeout_minutes * 60), # Automated kill-switch guardrail
        "tasks": [
            {
                "task_key": "extract_metadata_task",
                "existing_cluster_id": cluster_id,
                "timeout_seconds": int(timeout_minutes * 60),
                "notebook_task": {
                    "notebook_path": notebook_path,
                    "base_parameters": base_parameters or {}
                }
            }
        ]
    }
    data, err = api_request(host, token, "/api/2.1/jobs/runs/submit", method="POST", payload=payload)
    if err: return None, err
    return data.get("run_id"), None

def cancel_notebook_run(host, token, run_id):
    if not host or not token or not run_id:
        return False, "Missing host, token, or run_id."
    data, err = api_request(host, token, "/api/2.1/jobs/runs/cancel", method="POST", payload={"run_id": run_id})
    if err:
        return False, err
    return True, None

def get_run_status(host, token, run_id):
    data, err = api_request(host, token, "/api/2.1/jobs/runs/get", method="GET", payload={"run_id": run_id})
    if err:
        return None, err

    state = data.get("state", {})
    run_url = data.get("run_page_url")
    task_err = ""
    task_run_id = None
    output_logs = None
    
    # Extract accurate cluster execution metrics
    start_time_ms = data.get("start_time") or 0
    end_time_ms = data.get("end_time") or 0
    exec_duration_ms = data.get("execution_duration") or 0
    setup_duration_ms = data.get("setup_duration") or 0

    tasks = data.get("tasks", [])
    if tasks:
        t0 = tasks[0]
        task_run_id = t0.get("run_id")
        t_state = t0.get("state", {})
        task_err = t_state.get("state_message", "")
        if not run_url:
            run_url = t0.get("run_page_url")
        if not exec_duration_ms:
            exec_duration_ms = t0.get("execution_duration") or 0
        if not setup_duration_ms:
            setup_duration_ms = t0.get("setup_duration") or 0
        if not start_time_ms:
            start_time_ms = t0.get("start_time") or 0
        if not end_time_ms:
            end_time_ms = t0.get("end_time") or 0

    # Calculate actual frozen duration from cluster timestamps
    total_ms = exec_duration_ms
    if not total_ms and start_time_ms:
        if end_time_ms:
            total_ms = max(0, end_time_ms - start_time_ms)
        else:
            total_ms = max(0, int(time.time() * 1000) - start_time_ms)
            
    exec_duration_sec = int(total_ms / 1000)

    # Pull notebook output and crash traces directly from Databricks API
    target_output_run_id = task_run_id or run_id
    out_data, out_err = api_request(
        host, token, "/api/2.1/jobs/runs/get-output", method="GET", payload={"run_id": target_output_run_id}
    )
    if out_data:
        err_msg = out_data.get("error") or out_data.get("error_trace")
        nb_out = (out_data.get("notebook_output") or {}).get("result")
        if err_msg:
            output_logs = f"❌ WORKLOAD EXCEPTION DETECTED:\n{err_msg}"
        elif nb_out:
            output_logs = str(nb_out)

    return {
        "life_cycle_state": state.get("life_cycle_state", "UNKNOWN"),
        "result_state": state.get("result_state"),
        "state_message": state.get("state_message") or task_err or "No error message reported.",
        "run_page_url": run_url,
        "task_run_id": task_run_id,
        "execution_duration_sec": exec_duration_sec,
        "is_finished": bool(end_time_ms or state.get("life_cycle_state") in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR")),
        "api_output_logs": output_logs
    }, None

def detect_this_workspace_context():
    info = {}
    try:
        ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
    except Exception:
        ctx = None

    def _opt(sc):
        try: return sc.get() if sc.isDefined() else None
        except Exception: return None

    if ctx:
        browser_host = _opt(ctx.browserHostName())
        api_host = _opt(ctx.apiUrl())
        
        if browser_host:
            clean_host = browser_host if browser_host.startswith("http") else f"https://{browser_host}"
        elif api_host:
            clean_host = api_host.rstrip("/")
        else:
            clean_host = None

        info["host"] = clean_host
        info["token"] = _opt(ctx.apiToken())
        info["cluster_id"] = _opt(ctx.clusterId())
        info["notebook_path"] = _opt(ctx.notebookPath())
        info["user_name"] = _opt(ctx.userName())

    # --- Robust Multi-Tier Fallbacks for Cluster ID ---
    if not info.get("cluster_id"):
        try:
            info["cluster_id"] = spark.conf.get("spark.databricks.clusterUsageTags.clusterId")
        except Exception:
            pass

    if not info.get("cluster_id"):
        try:
            info["cluster_id"] = spark.conf.get("spark.cluster.id")
        except Exception:
            pass

    if not info.get("cluster_id"):
        info["cluster_id"] = os.environ.get("DB_CLUSTER_ID")

    # Tags Parsing (extracts cluster name and clusterId if still missing)
    tag_map = {}
    try:
        tags_raw = spark.conf.get("spark.databricks.clusterUsageTags.clusterAllTags")
        tags_list = json.loads(tags_raw) if isinstance(tags_raw, str) else tags_raw
        for item in tags_list:
            k, v = item.get("key"), item.get("value")
            if k and v: tag_map[k.strip().lower()] = v.strip()
    except Exception: pass

    if not info.get("cluster_id") and tag_map.get("clusterid"):
        info["cluster_id"] = tag_map.get("clusterid")

    info["tags"] = tag_map
    info["cluster_name"] = tag_map.get("clustername") or tag_map.get("cluster_name")
    if not info.get("cluster_name"):
        try: info["cluster_name"] = spark.conf.get("spark.databricks.clusterUsageTags.clusterName")
        except Exception: pass

    if not info.get("user_name"):
        try: info["user_name"] = spark.sql("SELECT current_user()").collect()[0][0]
        except Exception: pass
    if not info.get("user_name"):
        info["user_name"] = os.environ.get("DATABRICKS_USER") or os.environ.get("USER")

    return info

def check_active_cluster_runs(host, token, cluster_id):
    """Probes the Databricks Jobs API to find running jobs on the target cluster."""
    if not host or not token or not cluster_id:
        return []
    data, err = api_request(host, token, "/api/2.1/jobs/runs/list", method="GET", payload={"active_only": "true", "limit": 25})
    if err or not data:
        return []
    active = []
    for r in data.get("runs", []):
        for t in r.get("tasks", []):
            if t.get("existing_cluster_id") == cluster_id:
                active.append({
                    "run_id": r.get("run_id"),
                    "creator": r.get("creator_user_name", "Unknown"),
                    "run_page_url": r.get("run_page_url")
                })
                break
    return active

def set_ui_locked(locked: bool):
    """Prevents users from tampering with configurations or launching duplicate runs while active."""
    for idx in [0, 1, 2, 3]:
        if locked:
            root_tabs.children[idx].add_class("dbx-tab-locked")
        else:
            root_tabs.children[idx].remove_class("dbx-tab-locked")
            
    is_running = APP_STATE.get("current_job", {}).get("life_cycle_state") in ("PENDING", "RUNNING")
    btn_start_extract.disabled = locked or is_running
    btn_cancel_job.disabled = not locked

def probe_catalog_capabilities(catalog):
    caps = {"catalog": catalog, "is_unity_catalog": catalog.lower() != "hive_metastore",
            "has_information_schema": False, "accessible": False, "error": None}
    try:
        if caps["is_unity_catalog"]:
            spark.sql(f"SELECT 1 FROM {catalog}.information_schema.tables LIMIT 1")
            caps["has_information_schema"] = True
        else:
            spark.sql(f"SHOW TABLES IN {catalog}.default")
        caps["accessible"] = True
    except Exception as e:
        caps["error"] = str(e)
        caps["accessible"] = False
    return caps

def make_download_button(payload_dict, filename, button_label):
    raw_json = json.dumps(payload_dict, indent=2)
    b64 = base64.b64encode(raw_json.encode()).decode()
    return f"""<a class='btn-dl' download='{filename}' href='data:application/json;charset=utf-8;base64,{b64}'>{button_label}</a>"""

def make_info_row(title, tooltip_text, widget, is_mandatory=False, label_width="240px"):
    star = "<span class='req-star'>*</span>" if is_mandatory else ""
    escaped_tip = html.escape(tooltip_text).replace("'", "&#39;")
    lbl_html = f"""
    <div style='width:{label_width}; display:flex; align-items:center; justify-content:flex-end; padding-right:12px; font-size:12px; font-weight:700; color:#1e293b; text-align:right;'>
        <span>{title}{star}</span>
        <span class='info-badge' title='{escaped_tip}'>ℹ</span>
    </div>
    """
    return widgets.HBox([widgets.HTML(lbl_html), widget], layout=widgets.Layout(align_items="center", margin="3px 0"))

# Reusable File Browser Helper (Supports Databricks Virtual Mounts & User Directory Browsing)
def list_workspace_dir_robust(path):
    """
    Lists directory contents robustly across standard OS filesystem,
    Databricks FUSE (/Workspace), and dbutils virtual mount paths.
    """
    norm = normalize_path(path)
    clean_p = norm.rstrip("/")
    
    # 1. Try standard os.scandir / os.listdir first
    try:
        if os.path.isdir(clean_p):
            entries = os.listdir(clean_p)
            json_files = [f for f in entries if f.endswith(".json")]
            subdirs = [f for f in entries if os.path.isdir(os.path.join(clean_p, f))]
            if json_files or subdirs:
                return subdirs, json_files, None
    except Exception:
        pass

    # 2. Fallback to dbutils.fs.ls for virtual Databricks mounts (e.g. /Workspace/Users)
    try:
        items = dbutils.fs.ls(clean_p)
        subdirs = []
        json_files = []
        for it in items:
            name = it.name.rstrip("/")
            if it.isDir() or it.size == 0:
                subdirs.append(name)
            elif name.endswith(".json"):
                json_files.append(name)
        return subdirs, json_files, None
    except Exception as e:
        return [], [], str(e)


def make_file_browser(title, default_path, on_select_callback):
    path_input = widgets.Text(
        value=default_path,
        description="Folder:",
        style={"description_width": "60px"},
        layout=widgets.Layout(width="420px")
    )
    btn_up = widgets.Button(description="⬆️ Up", layout=widgets.Layout(width="70px"))
    btn_open_dir = widgets.Button(description="📂 Open Folder", button_style="primary", layout=widgets.Layout(width="130px"))
    btn_ref = widgets.Button(description="Refresh", icon="refresh", layout=widgets.Layout(width="95px"))
    
    file_dropdown = widgets.Dropdown(
        options=["<Click Refresh>"],
        description="Select:",
        style={"description_width": "60px"},
        layout=widgets.Layout(width="720px")
    )
    status_msg = widgets.HTML()

    def refresh_files(selected_item=None):
        cur_path = path_input.value.strip() or "/Workspace/Users"
        path_input.value = cur_path

        subdirs, json_files, err = list_workspace_dir_robust(cur_path)
        
        if err and not (subdirs or json_files):
            file_dropdown.options = ["<Directory Not Accessible>"]
            status_msg.value = alert_html("amber", f"Could not list directory <code>{cur_path}</code>: {err}")
            return

        opts = []
        # Prepend directory items with folder icon
        for d in sorted(subdirs):
            opts.append(f"📁 {d}/")
        # Append json files with document icon
        for f in sorted(json_files):
            opts.append(f"📄 {f}")

        if opts:
            file_dropdown.options = opts
            if selected_item and selected_item in opts:
                file_dropdown.value = selected_item
            else:
                file_dropdown.value = opts[0]

            status_msg.value = f"<small style='color:#166534;'>Found {len(json_files)} JSON artifacts & {len(subdirs)} subfolders.</small>"
            
            # If the selected item is a file, trigger the snapshot callback immediately
            first_val = file_dropdown.value
            if first_val and first_val.startswith("📄 "):
                fname = first_val.replace("📄 ", "")
                on_select_callback(os.path.join(cur_path, fname))
        else:
            file_dropdown.options = ["<No items found>"]
            status_msg.value = alert_html("amber", f"Folder <code>{cur_path}</code> is empty or has no subdirectories/.json files.")

    def on_open_folder_clicked(_b=None):
        sel = file_dropdown.value
        cur_path = path_input.value.strip().rstrip("/")
        if sel and sel.startswith("📁 "):
            folder_name = sel.replace("📁 ", "").rstrip("/")
            new_path = f"{cur_path}/{folder_name}"
            path_input.value = new_path
            refresh_files()
        elif sel and sel.startswith("📄 "):
            fname = sel.replace("📄 ", "")
            on_select_callback(os.path.join(cur_path, fname))
            status_msg.value = alert_html("green", f"Selected snapshot: <code>{fname}</code>")

    def on_dropdown_change(change):
        sel = change.get("new")
        if not sel or sel.startswith("<"):
            return
        cur_path = path_input.value.strip().rstrip("/")
        if sel.startswith("📄 "):
            fname = sel.replace("📄 ", "")
            on_select_callback(os.path.join(cur_path, fname))
            status_msg.value = alert_html("green", f"Loaded snapshot: <code>{fname}</code>")

    def on_up_clicked(_b):
        cur_path = path_input.value.strip().rstrip("/")
        parent_dir = os.path.dirname(cur_path) or "/"
        path_input.value = parent_dir
        refresh_files()

    btn_ref.on_click(lambda _: refresh_files())
    btn_up.on_click(on_up_clicked)
    btn_open_dir.on_click(on_open_folder_clicked)
    file_dropdown.observe(on_dropdown_change, names="value")

    # Defer scan to avoid blocking the ipywidget comm handshake on load
    file_dropdown.options = ["<Click Refresh or Open Folder>"]

    return widgets.VBox([
        widgets.HTML(f"<b>{title}</b>"),
        widgets.HBox([path_input, btn_up, btn_open_dir, btn_ref]),
        file_dropdown,
        status_msg
    ], layout=widgets.Layout(padding="10px", border="1px solid #e2e8f0", border_radius="8px", width="820px"))

# =============================================================================
# GLOBAL STEP FORWARD NAVIGATION BUTTONS
# (Defined early so all validation callbacks and tab layouts have access)
# =============================================================================
btn_start_journey = widgets.Button(
    description="👉 Proceed to Step 2: Select Target Schema ➔", 
    button_style="primary", layout=widgets.Layout(width="400px", margin="8px 0")
)

btn_goto_scope = widgets.Button(
    description="👉 Step 1 Complete: Proceed to Scope & Filters ➔", 
    button_style="success", 
    layout=widgets.Layout(width="380px", display="none")
)

btn_goto_policy = widgets.Button(
    description="👉 Step 2 Complete: Proceed to Extraction Policy ➔", 
    button_style="success", 
    layout=widgets.Layout(width="380px", display="none")
)

btn_goto_extraction = widgets.Button(
    description="👉 Step 3 Complete: Proceed to Extraction Engine ➔", 
    button_style="success", 
    layout=widgets.Layout(width="380px")
)

btn_goto_explorer = widgets.Button(
    description="👉 Step 4 Complete: Inspect Snapshot in Explorer ➔",
    button_style="success",
    layout=widgets.Layout(width="380px")
)

btn_goto_diff = widgets.Button(
    description="👉 Step 5 Complete: Proceed to Step 6 (Differential Comparison) ➔",
    button_style="success", 
    layout=widgets.Layout(width="420px")
)

# -----------------------------------------------------------------------------
# 3. TAB 0 — 🏠 HOME & OPTIONAL PRESETS
# -----------------------------------------------------------------------------

home_html = """
<div class='dbx-card'>
    <h3 style='margin-top:0; color:#1e293b;'>Database Metadata Extraction & Comparison Utility</h3>
    <p style='color:#475569; font-size:13px;'>Zero-install utility to extract catalog metadata, profile table statistics, and compute cryptographic checksums across Databricks workspaces and metastores.</p>
    
    <div class='step-banner'>
        <h4 style='margin:4px 0 8px 0; color:#1e40af;'>🧭 Methodical Workflow Stages</h4>
        <ol style='padding-left:18px; line-height:1.75; font-size:12.5px; color:#334155;'>
            <li><b>Step 1 — 🔌 Environments:</b> Establish Databricks workspace connectivity, validate extractor notebook path, and probe catalog permissions.</li>
            <li><b>Step 2 — 🎯 Scope & Filters:</b> Select target schemas, specify table inclusion types (External vs Managed), and apply Delta Time Travel.</li>
            <li><b>Step 3 — 📐 Extraction Policy:</b> Tune inspection depth (Tiers 0–3 DDL, statistics, or SHA-256 hashes) and set table-specific overrides.</li>
            <li><b>Step 4 — 🚀 Extraction Engine:</b> Run pre-flight micro-benchmarks, trigger isolated extraction jobs, and stream live execution logs.</li>
            <li><b>Step 5 — 🔎 Snapshot Explorer:</b> Inspect column schemas, data distributions, storage features, and security ACLs for any completed run.</li>
            <li><b>Step 6 — ⚖️ Differential Comparison:</b> Perform automated cross-metastore parity audits (Baseline A vs. Target B) with CSV/ZIP exports.</li>
        </ol>
    </div>
</div>
"""

preset_dropdown = widgets.Dropdown(
    options=[
        ("🎯 Balanced Single-Pass Profiling (Recommended: Tiers 0, 1 & Streaming Stats)", "balanced"),
        ("⚡ Fast DDL & Structural Discovery (Dry Run: Tier 0 & Tier 1 only, 0 data reads)", "dry"),
        ("🔒 Deep Cryptographic Parity (Full Scan: All Tiers + SHA-256 Row Hashes)", "full_parity"),
        ("-- Custom / Unset (Manually configure in Step 3) --", None)
    ],
    value="balanced", description="Active Preset:", style={"description_width": "120px"}, layout=widgets.Layout(width="640px")
)
preset_status = widgets.HTML(alert_html("green", "🎯 <b>Recommended Balanced Profiling Active:</b> Single-pass streaming stats enabled (Tiers 0 & 1 + row counts, null counts, min/max/avg)."))

def on_preset_selected(change):
    choice = change.get("new")
    if not choice:
        preset_status.value = ""
        return
    
    if choice == "dry":
        exec_mode_dropdown.value = "dry"
        for cb in t0_cbs.values(): cb.value = True
        for cb in t1_cbs.values(): cb.value = True
        for cb in t2_cbs.values(): cb.value = False
        for cb in t3_cbs.values(): cb.value = False
        preset_status.value = alert_html("green", "⚡ <b>Fast DDL Preset Applied:</b> Dry-run mode activated (Tiers 0 & 1 only. Zero row data read).")
    elif choice == "balanced":
        exec_mode_dropdown.value = "sample"
        sample_limit_input.value = 10000
        for cb in t0_cbs.values(): cb.value = True
        for cb in t1_cbs.values(): cb.value = True
        for k, cb in t2_cbs.items(): cb.value = (k in {"row_count", "null_count", "min", "max", "avg"})
        for cb in t3_cbs.values(): cb.value = False
        preset_status.value = alert_html("green", "🎯 <b>Balanced Profiling Preset Applied:</b> Sample mode activated (10,000 rows, fast streaming stats, no shuffle).")
    elif choice == "full_parity":
        exec_mode_dropdown.value = "full"
        for cb in t0_cbs.values(): cb.value = True
        for cb in t1_cbs.values(): cb.value = True
        for cb in t2_cbs.values(): cb.value = True
        for cb in t3_cbs.values(): cb.value = True
        preset_status.value = alert_html("amber", "🔒 <b>Deep Parity Preset Applied:</b> Full dataset scan + full-table SHA-256 cryptographic hashing active.")
    
    evaluate_scope_state()

preset_dropdown.observe(on_preset_selected, names="value")

btn_start_journey = widgets.Button(
    description="👉 Start Configuration at Step 1: Environments ➔", 
    button_style="primary", layout=widgets.Layout(width="400px", margin="8px 0")
)

tab0_home = widgets.VBox([
    widgets.HTML(home_html),
    widgets.VBox([
        widgets.HTML("""
        <div style='margin-bottom:6px;'>
            <b>⚡ Optional Accelerator: Extraction Policy Presets</b><br>
            <small style='color:#64748b;'>
                <b>Note:</b> Presets are entirely optional. Only use this if you want to quickly pre-populate 
                <b>Tab 3: Extraction Policy</b> with standard team profiling levels. If you prefer to manually configure your 
                profiling depth or extract standalone metadata, skip this section and proceed directly to Step 1.
            </small>
        </div>
        """),
        widgets.HBox([preset_dropdown]),
        preset_status,
        btn_start_journey
    ], layout=widgets.Layout(margin="10px 0", padding="14px", border="1px solid #cbd5e1", border_radius="8px"))
])

# -----------------------------------------------------------------------------
# 4. TAB 1 — 🔌 ENVIRONMENTS (Step 1)
# -----------------------------------------------------------------------------
lbl_style = {"description_width": "260px"}
wide_layout = widgets.Layout(width="780px")

env_checklist_output = widgets.HTML()
btn_goto_scope = widgets.Button(
    description="👉 Step 1 Complete: Proceed to Scope & Filters ➔", 
    button_style="success", layout=widgets.Layout(width="380px", display="none")
)



host_input = widgets.Text(
    description="Workspace Host URL: *", placeholder="https://adb-xxx.azuredatabricks.net (MANDATORY)", 
    style=lbl_style, layout=wide_layout, tooltip="[MANDATORY] Target Databricks workspace URL."
)
pat_input = widgets.Password(
    description="Personal Access Token: *", placeholder="dapi... (MANDATORY)", 
    style=lbl_style, layout=wide_layout, tooltip="[MANDATORY] PAT token with workspace read and cluster run rights."
)
nb_path_input = widgets.Text(
    value=DEFAULT_NB_PROMPT, description="Extractor Notebook Path: *", 
    style=lbl_style, layout=wide_layout, tooltip="[MANDATORY] Path to the databricks_schema_migration_validator extractor notebook."
)

cluster_id_input = widgets.Text(
    description="Cluster ID: *", placeholder="0402-123456-abc123 (MANDATORY)", 
    style=lbl_style, layout=widgets.Layout(width="480px"), tooltip="[MANDATORY] Execution cluster ID."
)
cluster_name_input = widgets.Text(
    description="Cluster Name:", disabled=True, 
    style={"description_width": "110px"}, layout=widgets.Layout(width="290px")
)

catalog_input = widgets.Text(
    value="hive_metastore", description="Catalog: *", 
    placeholder="hive_metastore / unity_catalog (MANDATORY)", style=lbl_style, layout=wide_layout,
    tooltip="[MANDATORY] Source catalog name (e.g. hive_metastore or UC catalog name)."
)

btn_detect = widgets.Button(
    description="🔍 Auto-Detect Workspace", button_style="primary", layout=widgets.Layout(width="240px"),
    tooltip="Queries active Databricks runtime context to auto-fill cluster and host details."
)
detected_context_output = widgets.HTML()

btn_probe_catalog = widgets.Button(
    description="🔍 Probe Catalog Capabilities", button_style="warning", layout=widgets.Layout(width="260px")
)
catalog_probe_status = widgets.HTML()

def mark_detect_completed():
    btn_detect.description = "🔄 Re-Detect Workspace"
    btn_detect.button_style = "info"

def mark_probe_completed(success=True):
    if success:
        btn_probe_catalog.description = "✅ Re-Probe Catalog"
        btn_probe_catalog.button_style = "success"
    else:
        btn_probe_catalog.description = "🔍 Probe Catalog Capabilities"
        btn_probe_catalog.button_style = "warning"

def make_notebook_navigator(host_w, pat_w, target_w, on_select_cb):
    cur_dir = widgets.Text(value="/Workspace", description="Directory:", style={"description_width": "90px"}, layout=widgets.Layout(width="450px"))
    item_sel = widgets.Select(options=[], layout=widgets.Layout(width="760px", height="170px"))
    btn_up = widgets.Button(description="⬆️ Up", layout=widgets.Layout(width="80px"))
    btn_enter_dir = widgets.Button(description="📂 Open Folder", layout=widgets.Layout(width="130px"))
    status = widgets.HTML()
    cache = {}
    state = {"is_refreshing": False, "last_click": 0, "last_item": None}

    def refresh(path):
        h, t = host_w.value.strip(), pat_w.value.strip()
        if not h or not t:
            status.value = alert_html("amber", "Populate Host URL and PAT above to browse workspace.")
            return
        objs, err = list_workspace_path(h, t, path)
        if err:
            status.value = alert_html("red", f"Browse error: {err}")
            return
        
        state["is_refreshing"] = True
        cache.clear()
        opts = []
        for o in sorted(objs, key=lambda x: (x.get("object_type") != "DIRECTORY", x.get("path"))):
            name = os.path.basename(o.get("path"))
            otype = o.get("object_type")
            is_gui = "gui" in name.lower()
            
            if otype in ("DIRECTORY", "REPO"):
                lbl = f"📁 {name}"
                opts.append(lbl)
                cache[lbl] = o
            elif otype == "NOTEBOOK":
                if is_gui:
                    lbl = f"🔒 {name} (Excluded: GUI Notebook)"
                    opts.append(lbl)
                    cache[lbl] = {**o, "_invalid": "Cannot select GUI interface notebook."}
                elif name.startswith(EXTRACTOR_PREFIX):
                    lbl = f"📄 {name} [Valid Extractor — Click to Select]"
                    opts.append(lbl)
                    cache[lbl] = o
                else:
                    lbl = f"🔒 {name} (Invalid Extractor Prefix)"
                    opts.append(lbl)
                    cache[lbl] = {**o, "_invalid": f"Notebook filename must start with '{EXTRACTOR_PREFIX}'"}
        cur_dir.value = path
        item_sel.options = opts
        item_sel.value = None
        state["is_refreshing"] = False

    def on_up(_b):
        p = os.path.dirname(cur_dir.value.rstrip("/")) or "/"
        refresh(p)

    def on_enter_clicked(_b):
        s = item_sel.value
        if not s or s not in cache: return
        obj = cache[s]
        if obj.get("object_type") in ("DIRECTORY", "REPO"):
            refresh(obj.get("path"))

    def handle_item_interaction(change):
        if state["is_refreshing"]:
            return
        s = change.get("new")
        if not s or s not in cache: 
            return
        obj = cache[s]
        otype = obj.get("object_type")

        now = time.time()
        is_repeat = (s == state["last_item"]) and ((now - state["last_click"]) < 0.6)
        state["last_click"] = now
        state["last_item"] = s

        # Single click automatically opens directories, or selects valid notebooks immediately
        if otype in ("DIRECTORY", "REPO"):
            refresh(obj.get("path"))
            return

        if otype == "NOTEBOOK":
            if obj.get("_invalid"):
                status.value = alert_html("red", f"Cannot select: {obj['_invalid']}")
                return
            target_w.value = obj.get("path")
            status.value = alert_html("green", f"Selected: <code>{obj.get('path')}</code>")
            box.layout.display = "none"
            toggle.description = "📂 Browse Notebook..."
            on_select_cb()


    item_sel.observe(handle_item_interaction, names="value")
    btn_up.on_click(on_up)
    btn_enter_dir.on_click(on_enter_clicked)
    
    toggle = widgets.Button(description="📂 Browse Notebook...", layout=widgets.Layout(width="220px", margin="0 0 8px 265px"))
    box = widgets.VBox([
        widgets.HTML("<small style='color:#64748b;'>Click folder and press 'Open Folder' (or double-click folder). Click a valid extractor notebook to select and close.</small>"),
        widgets.HBox([cur_dir, btn_up, btn_enter_dir]), 
        item_sel, 
        status
    ], layout=widgets.Layout(border="1px solid #cbd5e1", padding="12px", margin="4px 0 12px 265px", display="none", width="780px"))

    def toggle_view(_b):
        if box.layout.display == "none":
            box.layout.display = ""
            toggle.description = "✖️ Close Browser"
            refresh(cur_dir.value)
        else:
            box.layout.display = "none"
            toggle.description = "📂 Browse Notebook..."

    toggle.on_click(toggle_view)
    return widgets.VBox([toggle, box])

nb_browser = make_notebook_navigator(host_input, pat_input, nb_path_input, lambda: on_notebook_path_change())

# Storage Targets
out_cat_input = widgets.Text(
    value="", description="Audit Catalog Override: [Optional]", style=lbl_style, layout=wide_layout,
    placeholder="Default: Inherits Catalog from above (currently: hive_metastore)",
    tooltip="Catalog where extraction Delta tables and audit records will be stored."
)
out_schema_input = widgets.Text(
    value="", description="Audit Schema Override: [Optional]", style=lbl_style, layout=wide_layout, 
    placeholder=f"Default: {DEFAULT_STORAGE_SCHEMA}",
    tooltip="Schema to hold extraction Delta tables."
)
out_table_input = widgets.Text(
    value="", description="Audit Table Override: [Optional]", style=lbl_style, layout=wide_layout, 
    placeholder="Default: extraction_results",
    tooltip="Delta table name receiving flattened check results."
)
out_archive_input = widgets.Text(
    value="", description="Snapshot Archive Path: [Optional]", style=lbl_style, layout=wide_layout, 
    placeholder=f"Default: /Workspace/Users/{{user}}/{DEFAULT_STORAGE_SCHEMA}",
    tooltip="Base directory path where snapshot JSON files are saved."
)

classification_dropdown = widgets.Dropdown(
    options=["Confidential", "Internal", "Public", "Secret"],
    value="Confidential",
    description="Data Classification:",
    style={"description_width": "260px"},
    layout=wide_layout
)

privacy_notice_banner = widgets.HTML("""
<div class='dbx-alert alert-amber' style='font-size:12px; margin-top:10px;'>
    ⚖️ <b>Data Privacy & Compliance Notice:</b><br>
    This profiling tool extracts schema definitions, column summaries, and statistical metric bounds. 
    Execution runs under the current authenticated identity and cannot access tables or schemas 
    outside your granted access rights. Because sample values or metric boundaries may be captured in the output JSON, 
    enterprise data classification, storage governance, and data privacy policies strictly apply 
    to the generated artifacts. If Unity Catalog is detected, columns tagged with <code>PII</code>, 
    <code>Confidential</code>, or <code>Restricted</code> are automatically excluded from deep profiling.
</div>
""")

def update_storage_placeholders(change):
    cat_val = (change.get("new") or "hive_metastore").strip() or "hive_metastore"
    out_cat_input.placeholder = f"Default: Inherits Catalog from above (currently: {cat_val})"
catalog_input.observe(update_storage_placeholders, names="value")

# Clear internal widget descriptions so they don't collide with custom info labels
for w in [host_input, pat_input, nb_path_input, cluster_id_input, catalog_input, classification_dropdown, out_cat_input, out_schema_input, out_table_input, out_archive_input]:
    w.description = ""

row_host = make_info_row("Workspace Host URL", "Full URL of target Databricks workspace (e.g. https://adb-xxx.azuredatabricks.net). Auto-detected on startup.", host_input, is_mandatory=True)
row_pat = make_info_row("Personal Access Token", "Databricks PAT token with workspace read and cluster execution permissions. Auto-populated from ephemeral notebook context.", pat_input, is_mandatory=True)
row_nb = make_info_row("Extractor Notebook Path", "Workspace path to 'databricks_schema_migration_validator'. Must begin with this prefix and cannot be a GUI notebook.", nb_path_input, is_mandatory=True)
row_cluster = make_info_row("Execution Cluster ID", "Active Databricks cluster ID that will execute the remote extraction Spark tasks.", widgets.HBox([cluster_id_input, cluster_name_input]), is_mandatory=True)
row_catalog = make_info_row("Source Catalog", "The catalog containing tables to extract (e.g. 'hive_metastore' or Unity Catalog name).", catalog_input, is_mandatory=True)

row_classification = make_info_row("Data Classification", "Classification label tag (Confidential, Internal, Public, Secret) applied to all downstream audit Delta tables.", classification_dropdown)
row_out_cat = make_info_row("Audit Catalog Override", "Target catalog where extraction metadata Delta tables will be written. Defaults to the source catalog if left blank.", out_cat_input)
row_out_sch = make_info_row("Audit Schema Override", "Target database/schema where extraction audit tables are created (default: schema_metadata_store).", out_schema_input)
row_out_tbl = make_info_row("Audit Table Override", "Target Delta table name where flattened check results are appended (default: extraction_results).", out_table_input)
row_out_archive = make_info_row("Snapshot Base Path", "Directory where consolidated full JSON run archives are stored (default: /Workspace/Users/{user}/audit_metadata).", out_archive_input)

tab1_env = widgets.VBox([
    widgets.HTML("""
        <div class='dbx-section-title'>1. Step 1 — Databricks Environment & Connection</div>
        <p style='color:#475569; font-size:12.5px; margin-top:2px;'>
            Establish workspace connectivity, designate the remote execution cluster, and probe catalog access. Hover over any <span class='info-badge' title='Informational guidance badge'>ℹ</span> badge for guidance.
        </p>
    """),
    env_checklist_output,
    btn_detect, detected_context_output,
    row_host,
    row_pat,
    row_nb, nb_browser,
    row_cluster,
    row_catalog,
    widgets.HBox([btn_probe_catalog, catalog_probe_status], layout=widgets.Layout(margin="6px 0 6px 240px")),
    widgets.HTML(f"<hr style='margin:14px 0;'><div class='dbx-section-title'>Metadata Output & Storage Settings</div>"),
    row_classification,
    privacy_notice_banner,
    row_out_cat,
    row_out_sch,
    row_out_tbl,
    row_out_archive,
    widgets.HTML("<hr style='margin:14px 0;'>"),
    widgets.HBox([btn_goto_scope], layout=widgets.Layout(justify_content="flex-end"))
])

tab1_env.add_class("dbx-card")

# -----------------------------------------------------------------------------
# 5. TAB 2 — 🎯 TARGET SCOPE & FILTERS (Step 2)
# -----------------------------------------------------------------------------
scope_checklist_output = widgets.HTML()
btn_goto_policy = widgets.Button(
    description="👉 Step 2 Complete: Proceed to Extraction Policy ➔", 
    button_style="success", layout=widgets.Layout(width="380px", display="none")
)

RAW_DISCOVERED_SCHEMAS = []

schema_filter_input = widgets.Text(
    placeholder="🔍 Filter schema list...",
    description="Filter Schemas:",
    style={"description_width": "110px"},
    layout=widgets.Layout(width="270px")
)
btn_refresh_schemas = widgets.Button(description="🔄 Refresh Schemas", layout=widgets.Layout(width="180px"))
schema_status = widgets.HTML()

schema_selector = widgets.SelectMultiple(
    options=[],
    value=(),
    layout=widgets.Layout(width="780px", height="130px")
)

def has_user_selected_valid_schema():
    """Returns True ONLY if user explicitly chose an actual database/schema (not empty, placeholder, or prompt)."""
    raw_val = schema_selector.value
    # Flatten if nested tuple/list
    items = raw_val if isinstance(raw_val, (tuple, list)) else [raw_val]
    
    clean_vals = []
    for s in items:
        actual_str = s[0] if isinstance(s, (tuple, list)) and len(s) > 0 else s
        if isinstance(actual_str, str) and actual_str:
            clean = actual_str.strip()
            if not clean.startswith("--") and not clean.startswith("<") and clean != "Click 'Refresh Schemas'":
                clean_vals.append(clean)
    return len(clean_vals) > 0


def on_schema_filter_change(change):
    query = (change.get("new") or "").strip().lower()
    if not RAW_DISCOVERED_SCHEMAS:
        return
        
    filtered = [s for s in RAW_DISCOVERED_SCHEMAS if query in s.lower()] if query else list(RAW_DISCOVERED_SCHEMAS)
    current_selected = list(schema_selector.value)
    retained = [s for s in current_selected if s in filtered]
    
    # Crucial in ipywidgets: clear value first to avoid trait validation collision with old options!
    schema_selector.value = ()
    schema_selector.options = filtered if filtered else ["<No matching schemas>"]
    if retained:
        schema_selector.value = retained
    
    evaluate_scope_state()

schema_filter_input.observe(on_schema_filter_change, names="value")

chk_external = widgets.Checkbox(value=True, description="EXTERNAL Tables (Default)", indent=False, layout=widgets.Layout(width="230px"))
chk_managed = widgets.Checkbox(value=False, description="MANAGED Tables", indent=False, layout=widgets.Layout(width="200px"))
chk_view = widgets.Checkbox(value=False, description="VIEW Objects", indent=False, layout=widgets.Layout(width="180px"))
chk_streaming = widgets.Checkbox(value=False, description="STREAMING Tables", indent=False, layout=widgets.Layout(width="200px"))
scope_object_warning = widgets.HTML()

def evaluate_scope_warnings(_change=None):
    selected_types = []
    if chk_external.value: selected_types.append("EXTERNAL")
    if chk_managed.value: selected_types.append("MANAGED")
    if chk_view.value: selected_types.append("VIEW")
    if chk_streaming.value: selected_types.append("STREAMING_TABLE")

    if not selected_types:
        scope_object_warning.value = alert_html("red", "❌ <b>No object types selected:</b> Select at least one object type (e.g. EXTERNAL Tables) or no tables will be in scope.")
    elif set(selected_types) == {"EXTERNAL"}:
        scope_object_warning.value = alert_html("green", "✅ Target Scope: <b>EXTERNAL Tables only</b> (Recommended for cloud storage schema migrations).")
    else:
        scope_object_warning.value = alert_html(
            "amber", 
            f"⚠️ <b>Mixed Object Types Active ({', '.join(selected_types)}):</b> "
            "Note that Views, Streaming Tables, and Managed Tables do not always share identical underlying physical storage paths across metastores."
        )

for cb in (chk_external, chk_managed, chk_view, chk_streaming):
    cb.observe(evaluate_scope_warnings, names="value")
evaluate_scope_warnings()

included_objects_in = widgets.Textarea(
    description="Allowlist Tables: [Optional]", style=lbl_style, layout=widgets.Layout(width="780px", height="65px"),
    placeholder="Explicit list of tables to profile (e.g. table_a, table_b). Overrides exclusions."
)
excluded_objects_in = widgets.Textarea(
    description="Blocklist Tables: [Optional]", style=lbl_style, layout=widgets.Layout(width="780px", height="65px"),
    placeholder="Explicit table names to bypass completely."
)
table_col_exclusions_in = widgets.Textarea(
    value='{\n  "sample_table": ["col1", "col2"]\n}', 
    description="Table Column Exclusions: [Optional]", style=lbl_style, layout=widgets.Layout(width="780px", height="75px"),
    placeholder='JSON mapping: {"table_name": ["col_to_skip"]}'
)
asof_datepicker = widgets.DatePicker(
    description="Snapshot Date (UTC):", 
    disabled=False, 
    style={"description_width": "160px"},
    layout=widgets.Layout(width="330px")
)
asof_time_input = widgets.Text(
    value="00:00:00", 
    description="Time (UTC):", 
    placeholder="HH:MM:SS",
    style={"description_width": "90px"}, 
    layout=widgets.Layout(width="210px")
)
btn_clear_asof = widgets.Button(
    description="Clear (Head Commit)", 
    layout=widgets.Layout(width="170px"),
    tooltip="Resets timestamp so extraction reads the latest current version."
)
asof_feedback = widgets.HTML("<small style='color:#64748b; margin-left:8px;'>Default: <b>Latest Head Commit</b></small>")

def clear_asof_fields(_b):
    asof_datepicker.value = None
    asof_time_input.value = "00:00:00"
    asof_feedback.value = "<small style='color:#166534; margin-left:8px;'>✅ Cleared: Extraction will query <b>Head Commit (Latest)</b>.</small>"

def on_asof_date_changed(change):
    if change.get("new"):
        asof_feedback.value = f"<small style='color:#1e40af; margin-left:8px;'>⏱️ Time Travel active: <code>{change['new']}T{asof_time_input.value}Z</code> (Delta tables only).</small>"
    else:
        asof_feedback.value = "<small style='color:#64748b; margin-left:8px;'>Default: <b>Latest Head Commit</b></small>"

asof_datepicker.observe(on_asof_date_changed, names="value")
btn_clear_asof.on_click(clear_asof_fields)

asof_time_box = widgets.VBox([
    widgets.HTML("""
    <div style='margin-top:6px; margin-bottom:4px;'>
        <b>Delta Lake Time Travel (Point-in-Time Historical Snapshot):</b>
        <div style='font-size:11.5px; color:#475569; margin-top:2px;'>
            ℹ️ <i>Applies <code>TIMESTAMP AS OF</code> via Delta transaction logs. 
            <b>Requirement:</b> Tables must be Delta format. Non-Delta tables (Parquet, CSV, Views) 
            do not support historical versioning and will report an error if queried with time travel. Leave blank to query the latest data commit.</i>
        </div>
    </div>
    """),
    widgets.HBox([asof_datepicker, asof_time_input, btn_clear_asof, asof_feedback], layout=widgets.Layout(align_items="center"))
])

btn_export_scope = widgets.Button(description="📤 Export Scope JSON", layout=widgets.Layout(width="180px"))
scope_download_html = widgets.HTML()
scope_upload = widgets.FileUpload(accept=".json", multiple=False, description="📥 Import Scope JSON", layout=widgets.Layout(width="180px"))

# Previous Run Importer Widgets
prev_run_upload = widgets.FileUpload(
    accept=".json", 
    multiple=False, 
    description="♻️ Import Previous Run", 
    button_style="info",
    tooltip="Upload a previous extraction JSON file to automatically mirror its settings, catalog, and Delta Time Travel timestamp.",
    layout=widgets.Layout(width="210px")
)
prev_run_status = widgets.HTML()

def on_prev_run_uploaded(change):
    if not prev_run_upload.value:
        return
    try:
        uploaded_file = next(iter(prev_run_upload.value.values()))
        content = uploaded_file.get("content") or uploaded_file.tobytes()
        data = json.loads(content.decode("utf-8"))
        success, info = import_previous_run_metadata(data)
        if success:
            prev_run_status.value = alert_html(
                "green", 
                f"✅ Successfully inherited settings from run: <code>{info}</code> (Time Travel, Schema & Scope updated)."
            )
        else:
            prev_run_status.value = alert_html("red", f"Error parsing previous run: {info}")
    except Exception as e:
        prev_run_status.value = alert_html("red", f"Failed to upload run snapshot: {e}")

prev_run_upload.observe(on_prev_run_uploaded, names="value")

def get_scope_dict():
    types = []
    if chk_external.value: types.append("EXTERNAL")
    if chk_managed.value: types.append("MANAGED")
    if chk_view.value: types.append("VIEW")
    if chk_streaming.value: types.append("STREAMING_TABLE")
    
    # Filter out ALL placeholders and prompt strings
    # Filter out ALL placeholders and prompt strings (safely extracting string from tuples if needed)
    raw_schemas = schema_selector.value if isinstance(schema_selector.value, (tuple, list)) else [schema_selector.value]
    clean_schemas = []
    for s in raw_schemas:
        val = s[0] if isinstance(s, (tuple, list)) and len(s) > 0 else s
        if isinstance(val, str) and val:
            clean = val.strip()
            if not clean.startswith("--") and not clean.startswith("<") and clean != "Click 'Refresh Schemas'":
                clean_schemas.append(clean)

    return {
        "schemas": clean_schemas,
        "table_types": types,
        "included_objects": parse_list_field(included_objects_in.value),
        "excluded_objects": parse_list_field(excluded_objects_in.value),
        "table_column_exclusions": safe_json_loads(table_col_exclusions_in.value, {}),
        "as_of_timestamp": f"{asof_datepicker.value.strftime('%Y-%m-%d')}T{asof_time_input.value.strip()}Z" if asof_datepicker.value else None
    }

def import_previous_run_metadata(run_json):
    """
    Extracts configuration parameters from a previous run snapshot JSON
    and populates all corresponding GUI input fields.
    """
    try:
        # 1. Resolve Run Metadata & Config Payload
        run_meta = run_json.get("run_metadata") or {}
        raw_cfg = run_json.get("raw_results", {}).get("config") or {}
        
        # 2. Inherit Catalog & Target Schema
        cat_val = run_meta.get("catalog") or raw_cfg.get("source", {}).get("catalog")
        sch_val = run_meta.get("schema") or raw_cfg.get("source", {}).get("schema")
        if cat_val:
            catalog_input.value = cat_val
        if sch_val:
            schema_selector.options = list(set(list(schema_selector.options) + [sch_val]))
            schema_selector.value = [sch_val]

        # 3. Inherit Delta Time Travel (As-Of Timestamp)
        as_of_raw = run_meta.get("as_of_timestamp") or raw_cfg.get("source", {}).get("as_of_timestamp")
        if as_of_raw:
            # Expected format: YYYY-MM-DDTHH:MM:SSZ
            clean_ts = str(as_of_raw).replace("Z", "")
            if "T" in clean_ts:
                d_part, t_part = clean_ts.split("T")
                try:
                    asof_datepicker.value = datetime.strptime(d_part, "%Y-%m-%d").date()
                    asof_time_input.value = t_part.split(".")[0]
                except Exception:
                    pass
            elif " " in clean_ts:
                d_part, t_part = clean_ts.split(" ")
                try:
                    asof_datepicker.value = datetime.strptime(d_part, "%Y-%m-%d").date()
                    asof_time_input.value = t_part.split(".")[0]
                except Exception:
                    pass
        else:
            asof_datepicker.value = None
            asof_time_input.value = "00:00:00"

        # 4. Inherit Execution Mode & Profiling Parameters
        mode_val = run_meta.get("execution_mode") or raw_cfg.get("execution", {}).get("mode")
        if mode_val and mode_val in ["sample", "dry", "full"]:
            exec_mode_dropdown.value = mode_val

        sample_val = run_meta.get("sample_limit") or raw_cfg.get("execution", {}).get("sample_limit")
        if sample_val:
            sample_limit_input.value = int(sample_val)

        timeout_val = raw_cfg.get("execution", {}).get("timeout_minutes")
        if timeout_val:
            job_timeout_input.value = int(timeout_val)

        # 5. Inherit Scope & Filters
        excl = raw_cfg.get("exclusions", {})
        if "ignore_prefixes" in excl:
            ignore_prefixes_in.value = "\n".join(excl["ignore_prefixes"])
        if "ignore_suffixes" in excl:
            ignore_suffixes_in.value = "\n".join(excl["ignore_suffixes"])
        if "common_ignore_columns" in excl:
            common_ignore_cols_in.value = "\n".join(excl["common_ignore_columns"])
        if "excluded_objects" in excl:
            excluded_objects_in.value = "\n".join(excl["excluded_objects"])
        if "table_column_exclusions" in excl:
            table_col_exclusions_in.value = json.dumps(excl["table_column_exclusions"], indent=2)

        scope_cfg = raw_cfg.get("scope", {})
        if "included_objects" in scope_cfg:
            included_objects_in.value = "\n".join(scope_cfg["included_objects"])

        # 6. Re-evaluate State
        evaluate_environment_state()
        evaluate_scope_state()
        return True, run_meta.get("run_id") or "Previous Run"
    except Exception as e:
        return False, str(e)

def apply_scope_dict(data):
    try:
        if "schemas" in data and data["schemas"]:
            schema_selector.options = data["schemas"]
            schema_selector.value = data["schemas"][:3]
        if "table_types" in data:
            types = data["table_types"]
            chk_external.value = "EXTERNAL" in types
            chk_managed.value = "MANAGED" in types
            chk_view.value = "VIEW" in types
            chk_streaming.value = "STREAMING_TABLE" in types
        if "included_objects" in data:
            included_objects_in.value = "\n".join(data["included_objects"])
        if "excluded_objects" in data:
            excluded_objects_in.value = "\n".join(data["excluded_objects"])
        if "table_column_exclusions" in data:
            table_col_exclusions_in.value = json.dumps(data["table_column_exclusions"], indent=2)
        if "as_of_timestamp" in data:
            asof_override_input.value = data["as_of_timestamp"] or ""
        scope_import_status.value = alert_html("green", "Scope specification successfully imported.")
    except Exception as e:
        scope_import_status.value = alert_html("red", f"Failed to apply scope: {e}")
    evaluate_scope_state()

btn_export_scope.on_click(lambda _: setattr(scope_download_html, "value", make_download_button(get_scope_dict(), "target_scope.json", "⬇️ Download Scope JSON")))

def on_scope_upload(change):
    if not scope_upload.value: return
    try:
        uploaded_file = next(iter(scope_upload.value.values()))
        content = uploaded_file.get("content") or uploaded_file.tobytes()
        data = json.loads(content.decode("utf-8"))
        apply_scope_dict(data)
    except Exception as e:
        scope_import_status.value = alert_html("red", f"Scope upload error: {e}")

scope_upload.observe(on_scope_upload, names="value")

# Clear internal widget descriptions
for w in [schema_selector, included_objects_in, excluded_objects_in, table_col_exclusions_in]:
    w.description = ""

row_schema_sel = make_info_row("Target Schemas", "Select one or more database schemas to profile. Use Ctrl+Click (or Cmd+Click) to multi-select.", schema_selector, is_mandatory=True)
row_allowlist = make_info_row("Allowlist Tables", "Explicit list of specific table names to profile (comma or newline separated). If provided, only these tables are in scope.", included_objects_in)
row_blocklist = make_info_row("Blocklist Tables", "Explicit list of table names to completely bypass from all checks and profiling.", excluded_objects_in)
row_table_col_excl = make_info_row("Table Column Exclusions", "JSON map specifying columns to skip for specific tables: {\"table_name\": [\"col_to_skip\"]}.", table_col_exclusions_in)

tab2_scope = widgets.VBox([
    widgets.HTML("""
        <div class='dbx-section-title'>2. Step 2 — Target Database Schemas & Filtration Scope</div>
        <p style='color:#475569; font-size:12.5px; margin-top:2px;'>
            Designate target schemas, select eligible object types, and define table/column filtering rules. Hover over any <span class='info-badge' title='Informational guidance badge'>ℹ</span> badge for field guidance.
        </p>
    """),
    scope_checklist_output,
    widgets.HBox([
        btn_export_scope, 
        scope_upload, 
        prev_run_upload
    ], layout=widgets.Layout(gap="10px")),
    widgets.HBox([scope_download_html, prev_run_status]),
    widgets.HBox([schema_filter_input, btn_refresh_schemas], layout=widgets.Layout(margin="8px 0 4px 240px")),
    schema_status,
    row_schema_sel,
    widgets.HTML("""
        <div style='display:flex; align-items:center; margin:10px 0 4px 0;'>
            <b>Target Object Types:</b>
            <span class='info-badge' title='Filter tables by metastore type. EXTERNAL is strongly recommended for migration audits since unmanaged cloud files represent the true migration boundary.'>ℹ</span>
        </div>
    """),
    widgets.HBox([chk_external, chk_managed, chk_view, chk_streaming]),
    scope_object_warning,
    row_allowlist,
    row_blocklist,
    row_table_col_excl,
    asof_time_box,
    widgets.HTML("<hr style='margin:14px 0;'>"),
    widgets.HBox([btn_goto_policy], layout=widgets.Layout(justify_content="flex-end"))
])

tab2_scope.add_class("dbx-card")

# -----------------------------------------------------------------------------
# 6. TAB 3 — 📐 EXTRACTION POLICY & GRANULAR PROFILING (Step 3)
# -----------------------------------------------------------------------------
policy_checklist_output = widgets.HTML()

def make_info_row(title, tooltip_text, widget, is_mandatory=False, label_width="240px"):
    star = "<span class='req-star'>*</span>" if is_mandatory else ""
    escaped_tip = html.escape(tooltip_text).replace("'", "&#39;")
    lbl_html = f"""
    <div style='width:{label_width}; display:flex; align-items:center; justify-content:flex-end; padding-right:12px; font-size:12px; font-weight:700; color:#1e293b; text-align:right;'>
        <span>{title}{star}</span>
        <span class='info-badge' title='{escaped_tip}'>ℹ</span>
    </div>
    """
    return widgets.HBox([widgets.HTML(lbl_html), widget], layout=widgets.Layout(align_items="center", margin="4px 0"))

# Execution Environment Guardrails: Defaulted strictly to "full"
exec_mode_dropdown = widgets.Dropdown(
    options=[
        ("full — Thorough: Full dataset partition scan (Recommended)", "full"),
        ("sample — Fast Sample: Profiles & hashes top-N rows", "sample"),
        ("dry — Dry Run: Structural schema & DDL only (0 data reads)", "dry")
    ],
    value="full",
    layout=widgets.Layout(width="520px")
)

sample_limit_input = widgets.IntText(
    value=10000, 
    disabled=True, 
    layout=widgets.Layout(width="260px")
)

job_timeout_input = widgets.IntText(
    value=60, 
    layout=widgets.Layout(width="260px")
)

def on_exec_mode_changed(change):
    mode = change.get("new")
    sample_limit_input.disabled = (mode != "sample")

exec_mode_dropdown.observe(on_exec_mode_changed, names="value")

ignore_prefixes_in = widgets.Text(value="SHINE_", layout=widgets.Layout(width="520px"))
ignore_suffixes_in = widgets.Text(value="_KEY", layout=widgets.Layout(width="520px"))
common_ignore_cols_in = widgets.Textarea(
    value="row_kind\ndelta_createdt\nyyyy\nmm\ndd\nhhmmss",
    layout=widgets.Layout(width="520px", height="75px")
)

# Assemble Rows with Visible Tooltip Icons
row_exec_mode = make_info_row("Global Execution Mode", "Scan Depth: 'full' scans all table rows across all partitions (recommended default); 'sample' bounds inspection to top-N rows; 'dry' executes zero table reads (DDL metadata only).", exec_mode_dropdown, is_mandatory=True)
row_sample_limit = make_info_row("Sample Row Limit", "Row boundary limit when 'sample' mode is chosen. Automatically disabled when running in 'full' or 'dry' modes.", sample_limit_input, is_mandatory=True)
row_job_timeout = make_info_row("Job Timeout (Minutes)", "Automated kill-switch guardrail: Databricks Jobs API will cancel the remote extraction job if runtime exceeds this threshold.", job_timeout_input, is_mandatory=True)
row_prefixes = make_info_row("Ignore Column Prefixes", "Columns starting with any of these comma- or newline-separated prefixes are skipped from profiling and cryptographic hashing.", ignore_prefixes_in)
row_suffixes = make_info_row("Ignore Column Suffixes", "Columns ending with any of these comma- or newline-separated suffixes are skipped from profiling and cryptographic hashing.", ignore_suffixes_in)
row_common_cols = make_info_row("Common Ignore Columns", "Specific business or audit column names (such as CDC technical columns or partition date parts) to exclude globally across every table.", common_ignore_cols_in)

# -----------------------------------------------------------------------------
# 1. FULL-FIDELITY MASTER TIER CARDS (RESTORED WITH ALL DESCRIPTIONS & TAGS)
# -----------------------------------------------------------------------------
t0_meta = {
    "table_presence": (
        "Table Presence & Discovery", 
        "Confirms table exists in target catalog.",
        "Verifies that no tables were dropped, renamed, or missed during migration scoping."
    )
}
t0_cbs, t0_pane = build_tier_pane("Tier 0 Scope", "Table existence & scoping logic", t0_meta, {"table_presence"})

t1_meta = {
    "dtype": (
        "Data Types", 
        "Verifies exact Spark column datatypes (e.g. string vs varchar, bigint vs int).",
        "Catches unintended type widening, truncation, or implicit casting shifts across environments."
    ),
    "nullable": (
        "Nullability Spec", 
        "Preserves NOT NULL column specifications.",
        "Prevents silent data corruption from null entries entering columns requiring strict constraints."
    ),
    "comment": (
        "Column Comments", 
        "Field-level column descriptions and documentation.",
        "Ensures data dictionary, compliance, and governance metadata are preserved across workspaces."
    ),
    "ordinal_position": (
        "Column Sequence", 
        "Verifies column sequence order in table definitions.",
        "Critical for pipelines, fixed-width files, or positional SELECT * / INSERT INTO statements."
    ),
    "table_properties": (
        "TBLPROPERTIES", 
        "Compares table properties and Delta configuration flags.",
        "Detects discrepancies in Delta log retention, deletion vectors, CDC flags, or compression settings."
    ),
    "constraints": (
        "Constraints (PK/FK)", 
        "Primary key and foreign key catalog declarations.",
        "Validates relational entity integrity and data modeling constraints required by downstream BI tools."
    ),
    "grants": (
        "Grants & ACL Permissions", 
        "Table-level access permissions and privileges.",
        "Audits security compliance so user groups maintain identical read/write authorizations."
    ),
    "tags": (
        "Catalog Tags", 
        "Unity Catalog / Hive metadata tags and classifications.",
        "Verifies that data classifications, sensitivity labels, PII tags, and ownership annotations remain attached."
    )
}
t1_cbs, t1_pane = build_tier_pane(
    "Tier 1 Schema Metadata", 
    "Catalog schema & table properties (Fast, 0 rows read)", 
    t1_meta, 
    {"dtype", "nullable", "comment", "ordinal_position", "table_properties", "constraints", "tags"}
)

t2_meta = {
    "row_count": (
        "Row Count", 
        "Total table row count comparison.",
        "The fastest sanity check to detect dropped partitions, missed append batches, or partial table loads."
    ),
    "null_count": (
        "Null Counts", 
        "Frequency of null entries per column.",
        "Detects ETL transformation issues where invalid values were silently coerced or defaulted to NULL."
    ),
    "distinct_count": (
        "Distinct Counts (Cardinality)", 
        "Exact distinct value count per column.",
        "Ensures key distribution has not collapsed. Heavy on large tables due to multi-column shuffles!"
    ),
    "is_candidate_pk": (
        "Candidate PK Test", 
        "Tests if column has 100% unique, non-null values.",
        "Requires distinct count. Flags duplicate records or constraint breaks on natural business keys."
    ),
    "min": (
        "Min Value", 
        "Minimum value for numeric, string, or date columns.",
        "Flags missing historical partitions, lower boundary cutoff errors, or negative value corruptions."
    ),
    "max": (
        "Max Value", 
        "Maximum value for numeric, string, or date columns.",
        "Verifies that the latest partition and high-watermark transactions successfully synced."
    ),
    "avg": (
        "Average", 
        "Mathematical average across numerical columns.",
        "Rapidly identifies subtle numeric drift, scale precision rounding errors, or unit mismatches."
    ),
    "stddev": (
        "StdDev", 
        "Standard deviation across numerical columns.",
        "Detects statistical distribution shifts or outlier skews even when row counts match."
    ),
    "percentiles": (
        "Percentiles P5-P95", 
        "P5, P25, P50, P75, P95 distribution percentiles.",
        "Pinpoints data skew, median shifts, or abnormal clustering across numerical metrics."
    ),
    "duplicate_rows": (
        "Duplicate Rows Scan", 
        "Identifies full-row duplicate records across business columns.",
        "Full cluster shuffle across every column! Catches accidental Cartesian joins or non-idempotent writes."
    )
}
t2_cbs, t2_pane = build_tier_pane(
    "Tier 2 Statistical Profiling", 
    "Statistical metrics over table rows.", 
    t2_meta, 
    {"row_count", "null_count", "min", "max", "avg"}, 
    heavy_keys={"distinct_count", "is_candidate_pk", "stddev", "percentiles", "duplicate_rows"}
)

t3_meta = {
    "aggregate_checksum": (
        "Row Checksum Hash (SHA-256)", 
        "Order-independent cryptographic SHA-256 hash across all comparable columns.",
        "Absolute proof of 100% byte-for-byte parity. Forces cryptographic projection of all rows."
    ),
    "fingerprint_row_count": (
        "Hashed Row Count", 
        "Total rows successfully ingested and transformed by cryptographic hashing pipeline.",
        "Confirms exact row boundary hashed. Note: Activating Tier 3 triggers row-level data hashing!"
    )
}
t3_cbs, t3_pane = build_tier_pane(
    "Tier 3 Cryptographic Fingerprints", 
    "Cryptographic row hashing (Computationally intensive).", 
    t3_meta, 
    set(), 
    heavy_keys={"aggregate_checksum", "fingerprint_row_count"}
)

master_tier_tabs = widgets.Tab(children=[t0_pane, t1_pane, t2_pane, t3_pane])
for idx, name in enumerate(["Tier 0 (Scope)", "Tier 1 (DDL)", "Tier 2 (Stats)", "Tier 3 (Hashes)"]):
    master_tier_tabs.set_title(idx, name)

btn_reset_defaults = widgets.Button(
    description="🎯 Use Recommended Defaults", 
    button_style="success", 
    layout=widgets.Layout(width="240px"),
    tooltip="Applies optimal balanced configuration (Tiers 0, 1 & core stats; Tier 3 hashes disabled)."
)

def apply_recommended_defaults(_b=None):
    exec_mode_dropdown.value = "full"
    sample_limit_input.value = 10000
    sample_limit_input.disabled = True
    for cb in t0_cbs.values(): cb.value = True
    for k, cb in t1_cbs.items(): cb.value = True
    # Fast single-pass default: distinct_count and is_candidate_pk omitted to prevent cluster shuffles
    for k, cb in t2_cbs.items(): cb.value = (k in {"row_count", "null_count", "min", "max", "avg"})
    for cb in t3_cbs.values(): cb.value = False
    policy_import_status.value = alert_html("green", "✅ <b>Recommended Full Defaults Applied:</b> Full dataset partition scan active (Tiers 0, 1 & single-pass streaming stats). Distinct counts & hashes disabled by default.")
    if "check_heavy_runtime_advisories" in globals():
        check_heavy_runtime_advisories()
    if "evaluate_scope_state" in globals():
        evaluate_scope_state()

btn_reset_defaults.on_click(apply_recommended_defaults)

btn_export_policy = widgets.Button(description="📤 Export Policy JSON", layout=widgets.Layout(width="180px"))
policy_download_html = widgets.HTML()
policy_upload = widgets.FileUpload(accept=".json", multiple=False, description="📥 Import Policy JSON", layout=widgets.Layout(width="180px"))
policy_import_status = widgets.HTML()

# -----------------------------------------------------------------------------
# 2. DEDICATED PER-OBJECT CUSTOMIZER SANDBOX
# -----------------------------------------------------------------------------
TABLE_SPECIFIC_OVERRIDES = {}
RAW_DISCOVERED_TABLES = []
IS_UPDATING_CUSTOMIZER_UI = False

custom_table_search = widgets.Text(
    placeholder="🔍 Filter tables...",
    description="Filter:",
    style={"description_width": "50px"},
    layout=widgets.Layout(width="220px")
)

custom_table_selector = widgets.Dropdown(
    options=[("<Select Schema in Step 2>", "")],
    value="",
    description="Select Object:",
    style={"description_width": "100px"},
    layout=widgets.Layout(width="480px")
)

# Custom Editor Checkboxes
# Per-Table Execution Mode Customization
cust_table_mode = widgets.Dropdown(
    options=[
        ("Inherit Global Mode", "inherit"),
        ("full (Full Table Scan)", "full"),
        ("sample (Top-N Sampled Rows)", "sample"),
        ("dry (Schema / DDL Only)", "dry")
    ],
    value="inherit",
    description="Table Mode:",
    style={"description_width": "90px"},
    layout=widgets.Layout(width="260px")
)

cust_table_sample_limit = widgets.IntText(
    value=10000,
    description="Table Limit:",
    disabled=True,
    style={"description_width": "80px"},
    layout=widgets.Layout(width="180px")
)

def on_cust_table_mode_change(change):
    mode = change.get("new")
    cust_table_sample_limit.disabled = (mode != "sample")
    evaluate_live_customizer_state()

cust_table_mode.observe(on_cust_table_mode_change, names="value")
cust_table_sample_limit.observe(lambda _: evaluate_live_customizer_state(), names="value")

# Custom Editor Checkboxes
cust_cb_t1 = widgets.Checkbox(value=True, description="T1: Schema / DDL", indent=False, layout=widgets.Layout(width="150px"))
cust_cb_rc = widgets.Checkbox(value=True, description="Row Count", indent=False, layout=widgets.Layout(width="120px"))
cust_cb_null = widgets.Checkbox(value=True, description="Null Counts", indent=False, layout=widgets.Layout(width="120px"))
cust_cb_dist = widgets.Checkbox(value=False, description="Distinct Counts", indent=False, layout=widgets.Layout(width="140px"))
cust_cb_pk = widgets.Checkbox(value=False, description="PK Candidate", indent=False, layout=widgets.Layout(width="130px"))
cust_cb_minmax = widgets.Checkbox(value=True, description="Min / Max", indent=False, layout=widgets.Layout(width="120px"))
cust_cb_avg = widgets.Checkbox(value=True, description="Average", indent=False, layout=widgets.Layout(width="110px"))
cust_cb_std = widgets.Checkbox(value=False, description="StdDev", indent=False, layout=widgets.Layout(width="110px"))
cust_cb_pct = widgets.Checkbox(value=False, description="Percentiles", indent=False, layout=widgets.Layout(width="120px"))
cust_cb_dup = widgets.Checkbox(value=False, description="Duplicate Scan", indent=False, layout=widgets.Layout(width="130px"))
cust_cb_sha = widgets.Checkbox(value=False, description="SHA-256 Hash", indent=False, layout=widgets.Layout(width="130px"))

cust_cbs_map = {
    "t1": cust_cb_t1, "rc": cust_cb_rc, "null": cust_cb_null, "dist": cust_cb_dist, "pk": cust_cb_pk,
    "min": cust_cb_minmax, "avg": cust_cb_avg, "std": cust_cb_std, "pct": cust_cb_pct,
    "dup": cust_cb_dup, "sha": cust_cb_sha
}

# Quick Presets for the selected table
btn_pst_fact = widgets.Button(description="⚡ Fact Preset (Fast, No Shuffles)", layout=widgets.Layout(width="220px"))
btn_pst_parity = widgets.Button(description="🔒 Deep Parity (Full + Hash)", layout=widgets.Layout(width="200px"))
btn_pst_ddl = widgets.Button(description="📋 DDL Only (0 Reads)", layout=widgets.Layout(width="160px"))

def apply_fact_preset(_b):
    cust_cb_t1.value = True
    cust_cb_rc.value = True
    cust_cb_null.value = True
    cust_cb_minmax.value = True
    cust_cb_avg.value = True
    cust_cb_dist.value = False
    cust_cb_pk.value = False
    cust_cb_std.value = False
    cust_cb_pct.value = False
    cust_cb_dup.value = False
    cust_cb_sha.value = False
    evaluate_live_customizer_state()

def apply_parity_preset(_b):
    for cb in cust_cbs_map.values():
        cb.value = True
    evaluate_live_customizer_state()

def apply_ddl_preset(_b):
    cust_cb_t1.value = True
    for k, cb in cust_cbs_map.items():
        if k != "t1":
            cb.value = False
    evaluate_live_customizer_state()

btn_pst_fact.on_click(apply_fact_preset)
btn_pst_parity.on_click(apply_parity_preset)
btn_pst_ddl.on_click(apply_ddl_preset)

btn_save_table_custom = widgets.Button(
    description="💾 Save Custom Override for This Table",
    button_style="primary",
    layout=widgets.Layout(width="310px", height="34px")
)

btn_revert_table = widgets.Button(
    description="↺ Revert Table to Baseline",
    button_style="warning",
    disabled=True,
    layout=widgets.Layout(width="220px", height="34px")
)

customizer_status_html = widgets.HTML()
active_overrides_display = widgets.HTML()

def get_current_baseline_state():
    return {
        "t1": any(t1_cbs[k].value for k in t1_cbs),
        "rc": t2_cbs["row_count"].value,
        "null": t2_cbs["null_count"].value,
        "dist": t2_cbs["distinct_count"].value,
        "pk": t2_cbs["is_candidate_pk"].value,
        "min": t2_cbs["min"].value,
        "avg": t2_cbs["avg"].value,
        "std": t2_cbs["stddev"].value,
        "pct": t2_cbs["percentiles"].value,
        "dup": t2_cbs["duplicate_rows"].value,
        "sha": t3_cbs["aggregate_checksum"].value
    }

def get_current_editor_state():
    return {
        "t1": cust_cb_t1.value,
        "rc": cust_cb_rc.value,
        "null": cust_cb_null.value,
        "dist": cust_cb_dist.value,
        "pk": cust_cb_pk.value,
        "min": cust_cb_minmax.value,
        "avg": cust_cb_avg.value,
        "std": cust_cb_std.value,
        "pct": cust_cb_pct.value,
        "dup": cust_cb_dup.value,
        "sha": cust_cb_sha.value
    }

def evaluate_live_customizer_state():
    """Live comparison: evaluates whether current checkbox selections deviate from baseline or saved overrides."""
    if IS_UPDATING_CUSTOMIZER_UI:
        return
        
    table_name = custom_table_selector.value
    if not table_name:
        customizer_status_html.value = alert_html("amber", "Select an object above to configure.")
        return

    curr_ed = get_current_editor_state()
    base_st = get_current_baseline_state()
    is_saved = table_name in TABLE_SPECIFIC_OVERRIDES

    diffs_from_baseline = [k for k, v in curr_ed.items() if v != base_st.get(k)]
    
    if is_saved:
        btn_revert_table.disabled = False
        if diffs_from_baseline:
            customizer_status_html.value = alert_html(
                "blue", 
                f"⚡ <b>SAVED CUSTOM OVERRIDE ACTIVE</b> for <code>{table_name}</code> "
                f"(Deviates from baseline in <b>{len(diffs_from_baseline)}</b> check categories)."
            )
        else:
            customizer_status_html.value = alert_html(
                "amber", 
                f"ℹ️ <code>{table_name}</code> has a custom override entry, but its selections currently match the Baseline. "
                "Click <b>Revert Table to Baseline</b> to remove the override."
            )
    else:
        if diffs_from_baseline:
            btn_revert_table.disabled = False
            customizer_status_html.value = alert_html(
                "amber", 
                f"⚠️ <b>UNSAVED REFINEMENTS:</b> Checkbox selections deviate from Global Baseline in <b>{len(diffs_from_baseline)}</b> check(s). "
                "Click <b>Save Custom Override</b> to persist this override, or <b>Revert Table to Baseline</b> to reset."
            )
        else:
            btn_revert_table.disabled = True
            customizer_status_html.value = alert_html(
                "green", 
                f"✅ <code>{table_name}</code> is currently identical to the <b>Global Baseline</b>. "
                "Modify any check to create a custom table-specific override."
            )

# Bind live change events to every Section B checkbox
for cb in cust_cbs_map.values():
    cb.observe(lambda _: evaluate_live_customizer_state(), names="value")

def render_active_overrides_display():
    """Renders badges summarizing all objects deviating from baseline."""
    cnt = len(TABLE_SPECIFIC_OVERRIDES)
    if cnt == 0:
        active_overrides_display.value = (
            "<div style='font-size:12px; color:#64748b; margin-top:8px;'>"
            "<i>No custom overrides defined. All in-scope tables will execute using the Section A Global Baseline.</i>"
            "</div>"
        )
        return
        
    chips = []
    for tbl, cfg in sorted(TABLE_SPECIFIC_OVERRIDES.items()):
        t2 = cfg.get("tier2_options", {})
        parts = []
        if cfg.get("tier1_metadata"): parts.append("DDL")
        if t2.get("row_count"): parts.append("Count")
        if t2.get("distinct_count"): parts.append("Distinct")
        if t2.get("is_candidate_pk"): parts.append("PK-Test")
        if t2.get("duplicate_rows"): parts.append("Dups")
        if cfg.get("tier3_sha256"): parts.append("SHA256")
        summary_str = "+".join(parts) if parts else "None"
        
        chips.append(f"""
        <div style='display:inline-flex; align-items:center; background:#dbeafe; border:1px solid #3b82f6; border-radius:6px; padding:3px 9px; margin:3px 4px; font-size:12px;'>
            <b style='color:#1d4ed8; margin-right:6px;'>★ {tbl}:</b>
            <span style='color:#1e3a8a; font-family:monospace;'>[{summary_str}]</span>
        </div>
        """)
        
    active_overrides_display.value = f"""
    <div style='margin-top:10px; padding:12px; background:#eff6ff; border:1px solid #93c5fd; border-radius:8px;'>
        <div style='font-size:12.5px; font-weight:800; color:#1e40af; margin-bottom:6px;'>
            ⚡ Customized Objects: {cnt} table{'s' if cnt > 1 else ''} deviating from Global Baseline:
        </div>
        <div>{''.join(chips)}</div>
    </div>
    """

def refresh_dropdown_items(keep_selected_table=None):
    """Rebuilds dropdown options with explicit (label, value) tuples showing custom indicators."""
    global IS_UPDATING_CUSTOMIZER_UI
    IS_UPDATING_CUSTOMIZER_UI = True
    
    q = custom_table_search.value.strip().lower()
    filtered = [t for t in sorted(RAW_DISCOVERED_TABLES) if (not q or q in t.lower())]

    opts = []
    if not filtered:
        opts = [("<No tables match search or no schema selected>", "")]
        selected_val = ""
    else:
        for t in filtered:
            if t in TABLE_SPECIFIC_OVERRIDES:
                opts.append((f"★ [CUSTOM OVERRIDE] {t}", t))
            else:
                opts.append((f"• {t}", t))
                
        target = keep_selected_table if (keep_selected_table in filtered) else filtered[0]
        selected_val = target

    custom_table_selector.options = opts
    custom_table_selector.value = selected_val
    IS_UPDATING_CUSTOMIZER_UI = False
    
    if selected_val:
        sync_editor_to_table(selected_val)

def sync_editor_to_table(table_name):
    """Populates editor checkboxes and mode from stored overrides or the current global baseline."""
    global IS_UPDATING_CUSTOMIZER_UI
    if not table_name:
        return
        
    IS_UPDATING_CUSTOMIZER_UI = True
    if table_name in TABLE_SPECIFIC_OVERRIDES:
        cfg = TABLE_SPECIFIC_OVERRIDES[table_name]
        t2 = cfg.get("tier2_options", {})
        cust_table_mode.value = cfg.get("mode", "inherit")
        cust_table_sample_limit.value = cfg.get("sample_limit", 10000) or 10000
        cust_table_sample_limit.disabled = (cust_table_mode.value != "sample")
        cust_cb_t1.value = cfg.get("tier1_metadata", True)
        cust_cb_rc.value = t2.get("row_count", True)
        cust_cb_null.value = t2.get("null_count", True)
        cust_cb_dist.value = t2.get("distinct_count", False)
        cust_cb_pk.value = t2.get("is_candidate_pk", False)
        cust_cb_minmax.value = t2.get("min", True)
        cust_cb_avg.value = t2.get("avg", True)
        cust_cb_std.value = t2.get("stddev", False)
        cust_cb_pct.value = t2.get("percentiles", False)
        cust_cb_dup.value = t2.get("duplicate_rows", False)
        cust_cb_sha.value = cfg.get("tier3_sha256", False)
    else:
        cust_table_mode.value = "inherit"
        cust_table_sample_limit.value = 10000
        cust_table_sample_limit.disabled = True
        bl = get_current_baseline_state()
        for k, cb in cust_cbs_map.items():
            cb.value = bl.get(k, False)
            
    IS_UPDATING_CUSTOMIZER_UI = False
    evaluate_live_customizer_state()

def on_custom_table_selected(change):
    if IS_UPDATING_CUSTOMIZER_UI:
        return
    sel = change.get("new")
    if sel:
        sync_editor_to_table(sel)

custom_table_selector.observe(on_custom_table_selected, names="value")
custom_table_search.observe(lambda _: refresh_dropdown_items(custom_table_selector.value), names="value")

def on_save_custom_clicked(_b):
    tbl = custom_table_selector.value
    if not tbl:
        return
        
    # Resolve mode override
    tbl_mode_val = cust_table_mode.value
    resolved_mode = exec_mode_dropdown.value if tbl_mode_val == "inherit" else tbl_mode_val
    resolved_limit = cust_table_sample_limit.value if resolved_mode == "sample" else None

    TABLE_SPECIFIC_OVERRIDES[tbl] = {
        "mode": resolved_mode,
        "sample_limit": resolved_limit,
        "mode_setting": tbl_mode_val,
        "tier1_metadata": cust_cb_t1.value,
        "tier2_options": {
            "row_count": cust_cb_rc.value,
            "null_count": cust_cb_null.value,
            "distinct_count": cust_cb_dist.value,
            "is_candidate_pk": cust_cb_pk.value,
            "min": cust_cb_minmax.value,
            "max": cust_cb_minmax.value,
            "avg": cust_cb_avg.value,
            "stddev": cust_cb_std.value,
            "percentiles": cust_cb_pct.value,
            "duplicate_rows": cust_cb_dup.value
        },
        "tier3_sha256": cust_cb_sha.value
    }
    
    refresh_dropdown_items(keep_selected_table=tbl)
    render_active_overrides_display()
    evaluate_live_customizer_state()

def on_revert_custom_clicked(_b):
    tbl = custom_table_selector.value
    if not tbl:
        return
        
    # 1. Delete stored override if present
    if tbl in TABLE_SPECIFIC_OVERRIDES:
        del TABLE_SPECIFIC_OVERRIDES[tbl]
        
    # 2. Force checkboxes and mode back to Global Baseline
    global IS_UPDATING_CUSTOMIZER_UI
    IS_UPDATING_CUSTOMIZER_UI = True
    cust_table_mode.value = "inherit"
    cust_table_sample_limit.value = 10000
    cust_table_sample_limit.disabled = True
    bl = get_current_baseline_state()
    for k, cb in cust_cbs_map.items():
        cb.value = bl.get(k, False)
    IS_UPDATING_CUSTOMIZER_UI = False

    # 3. Rebuild dropdown labels to remove the star prefix
    refresh_dropdown_items(keep_selected_table=tbl)
    render_active_overrides_display()
    evaluate_live_customizer_state()

btn_save_table_custom.on_click(on_save_custom_clicked)
btn_revert_table.on_click(on_revert_custom_clicked)

def render_active_overrides_display():
    """Renders visual chips for every table with custom overrides."""
    cnt = len(TABLE_SPECIFIC_OVERRIDES)
    if cnt == 0:
        active_overrides_display.value = "<div style='font-size:12px; color:#64748b; margin-top:6px;'>All in-scope tables currently execute the Master Baseline checks.</div>"
        return
        
    chips = []
    for tbl, cfg in TABLE_SPECIFIC_OVERRIDES.items():
        t2 = cfg.get("tier2_options", {})
        parts = []
        if cfg.get("tier1_metadata"): parts.append("DDL")
        if t2.get("row_count"): parts.append("Count")
        if t2.get("distinct_count"): parts.append("Distinct")
        if t2.get("duplicate_rows"): parts.append("Dups")
        if cfg.get("tier3_sha256"): parts.append("SHA256")
        summary_str = "+".join(parts) if parts else "None"
        
        chips.append(f"""
        <div style='display:inline-flex; align-items:center; background:#dbeafe; border:1px solid #93c5fd; border-radius:6px; padding:3px 8px; margin:3px 4px; font-size:11.5px;'>
            <b style='color:#1e40af; margin-right:6px;'>📄 {tbl}:</b>
            <span style='color:#1e3a8a; font-family:monospace;'>[{summary_str}]</span>
        </div>
        """)
        
    active_overrides_display.value = f"""
    <div style='margin-top:10px; padding:10px; background:#ffffff; border:1px solid #cbd5e1; border-radius:8px;'>
        <div style='font-size:12px; font-weight:700; color:#1e293b; margin-bottom:6px;'>
            ⚡ Customized Objects ({cnt} Table{'s' if cnt > 1 else ''} with custom check overrides):
        </div>
        <div>{''.join(chips)}</div>
    </div>
    """

def refresh_customizer_tables():
    """Populates the master discovered table list from Spark/Metastore and refreshes the UI."""
    global RAW_DISCOVERED_TABLES
    cat = catalog_input.value.strip()
    raw_sel = schema_selector.value if isinstance(schema_selector.value, (tuple, list)) else [schema_selector.value]
    sel_schemas = []
    for s in raw_sel:
        val = s[0] if isinstance(s, (tuple, list)) and len(s) > 0 else s
        if isinstance(val, str) and val and not val.startswith("<") and not val.startswith("--"):
            sel_schemas.append(val.strip())
    
    tables = []
    if sel_schemas:
        try:
            raw_t = spark.sql(f"SHOW TABLES IN `{cat}`.`{sel_schemas[0]}`").collect()
            for r in raw_t:
                tname = getattr(r, "tableName", None) or (r[1] if len(r) > 1 else None)
                if tname and not getattr(r, "isTemporary", False):
                    tables.append(tname)
        except Exception:
            pass

    allowlist = parse_list_field(included_objects_in.value)
    if allowlist:
        tables = [t for t in tables if t in allowlist]

    RAW_DISCOVERED_TABLES = sorted(tables)
    refresh_dropdown_items(custom_table_selector.value)
    render_active_overrides_display()

# -----------------------------------------------------------------------------
# 3. POLICY EXPORT & IMPORT SERIALIZATION
# -----------------------------------------------------------------------------
def get_policy_dict():
    """Assembles baseline profiling settings plus explicit per-table overrides."""
    base_bl = get_current_baseline_state()
    
    # Resolve full specification map for all in-scope tables (safely handling both strings and (label, val) tuples)
    all_tbls = []
    for opt in custom_table_selector.options:
        val = opt[1] if isinstance(opt, (tuple, list)) else opt
        if isinstance(val, str) and val and not val.startswith("<"):
            all_tbls.append(val)
    full_table_spec = {}
    
    curr_mode = exec_mode_dropdown.value or "sample"
    curr_sample_limit = sample_limit_input.value if curr_mode == "sample" else None

    for t in all_tbls:
        if t in TABLE_SPECIFIC_OVERRIDES:
            spec_entry = dict(TABLE_SPECIFIC_OVERRIDES[t])
            if "mode" not in spec_entry:
                spec_entry["mode"] = curr_mode
            if "sample_limit" not in spec_entry:
                spec_entry["sample_limit"] = curr_sample_limit
            full_table_spec[t] = spec_entry
        else:
            full_table_spec[t] = {
                "mode": curr_mode,
                "sample_limit": curr_sample_limit,
                "tier1_metadata": base_bl["t1"],
                "tier2_options": {
                    "row_count": base_bl["rc"],
                    "null_count": base_bl["null"],
                    "distinct_count": base_bl["dist"],
                    "is_candidate_pk": base_bl["pk"],
                    "min": base_bl["min"],
                    "max": base_bl["min"],
                    "avg": base_bl["avg"],
                    "stddev": base_bl["std"],
                    "percentiles": base_bl["pct"],
                    "duplicate_rows": base_bl["dup"]
                },
                "tier3_sha256": base_bl["sha"]
            }

    return {
        "execution": {
            "mode": exec_mode_dropdown.value,
            "sample_limit": sample_limit_input.value if exec_mode_dropdown.value == "sample" else None,
            "timeout_minutes": job_timeout_input.value or 60
        },
        "ignore_rules": {
            "prefixes": parse_list_field(ignore_prefixes_in.value),
            "suffixes": parse_list_field(ignore_suffixes_in.value),
            "common_columns": parse_list_field(common_ignore_cols_in.value)
        },
        "profiling_tiers": {
            "tier0": {k: cb.value for k, cb in t0_cbs.items()},
            "tier1": {k: cb.value for k, cb in t1_cbs.items()},
            "tier2": {k: cb.value for k, cb in t2_cbs.items()},
            "tier3": {k: cb.value for k, cb in t3_cbs.items()}
        },
        "table_profiling_spec": full_table_spec
    }

def apply_policy_dict(data):
    try:
        ex = data.get("execution", {})
        if "mode" in ex: exec_mode_dropdown.value = ex["mode"]
        if "sample_limit" in ex and ex["sample_limit"]: sample_limit_input.value = ex["sample_limit"]
        if "timeout_minutes" in ex and ex["timeout_minutes"]: job_timeout_input.value = int(ex["timeout_minutes"])
        
        ig = data.get("ignore_rules", {})
        if "prefixes" in ig: ignore_prefixes_in.value = "\n".join(ig["prefixes"])
        if "suffixes" in ig: ignore_suffixes_in.value = "\n".join(ig["suffixes"])
        if "common_columns" in ig: common_ignore_cols_in.value = "\n".join(ig["common_columns"])
        
        tiers = data.get("profiling_tiers", {})
        for k, v in tiers.get("tier0", {}).items():
            if k in t0_cbs: t0_cbs[k].value = v
        for k, v in tiers.get("tier1", {}).items():
            if k in t1_cbs: t1_cbs[k].value = v
        for k, v in tiers.get("tier2", {}).items():
            if k in t2_cbs: t2_cbs[k].value = v
        for k, v in tiers.get("tier3", {}).items():
            if k in t3_cbs: t3_cbs[k].value = v

        # Rehydrate table overrides if present
        TABLE_SPECIFIC_OVERRIDES.clear()
        specs = data.get("table_profiling_spec", {})
        for tbl, s in specs.items():
            TABLE_SPECIFIC_OVERRIDES[tbl] = s
            
        render_active_overrides_display()
        if custom_table_selector.value:
            sync_editor_to_selected_table(custom_table_selector.value)
            
        policy_import_status.value = alert_html("green", "Extraction Policy & Table Overrides loaded successfully.")
    except Exception as e:
        policy_import_status.value = alert_html("red", f"Error loading policy: {e}")

btn_export_policy.on_click(lambda _: setattr(policy_download_html, "value", make_download_button(get_policy_dict(), "extraction_policy.json", "⬇️ Download Policy JSON")))

def on_policy_upload(change):
    if not policy_upload.value: return
    try:
        uploaded_file = next(iter(policy_upload.value.values()))
        content = uploaded_file.get("content") or uploaded_file.tobytes()
        data = json.loads(content.decode("utf-8"))
        apply_policy_dict(data)
    except Exception as e:
        policy_import_status.value = alert_html("red", f"Policy upload error: {e}")

policy_upload.observe(on_policy_upload, names="value")

# -----------------------------------------------------------------------------
# 4. TAB 3 COMPOSITE LAYOUT
# -----------------------------------------------------------------------------
customizer_box = widgets.VBox([
    widgets.HTML("""
    <div style='margin-bottom:6px;'>
        <b>🎯 Table-Specific Check Customizer (Optional):</b><br>
        <small style='color:#64748b;'>
            All tables inherit the Master Baseline above. Use this panel to select any massive fact table 
            or sensitive table to customize its specific checks without slowing down the rest of your run.
        </small>
    </div>
    """),
    widgets.HBox([custom_table_search, custom_table_selector], layout=widgets.Layout(align_items="center", gap="10px")),
    customizer_status_html,
    widgets.HBox([
        cust_table_mode, 
        cust_table_sample_limit
    ], layout=widgets.Layout(align_items="center", margin="4px 0 8px 0")),
    widgets.HTML("<b>Fast Presets for this table:</b>"),
    widgets.HBox([btn_pst_fact, btn_pst_parity, btn_pst_ddl]),
    widgets.HTML("<div style='margin-top:6px;'><b>Select Active Checks for this Table:</b></div>"),
    widgets.GridBox(
        [cust_cb_t1, cust_cb_rc, cust_cb_null, cust_cb_dist, cust_cb_pk, cust_cb_minmax, cust_cb_avg, cust_cb_std, cust_cb_pct, cust_cb_dup, cust_cb_sha],
        layout=widgets.Layout(grid_template_columns="repeat(4, 230px)", gap="4px 10px", padding="8px", background="#ffffff", border="1px solid #e2e8f0", border_radius="6px")
    ),
    widgets.HBox([btn_save_table_custom, btn_revert_table], layout=widgets.Layout(gap="10px", margin="8px 0")),
    active_overrides_display
], layout=widgets.Layout(padding="14px", border="1px solid #cbd5e1", border_radius="8px", background="#f8fafc", margin="12px 0"))

# -----------------------------------------------------------------------------
# HEAVY RUNTIME ADVISORY LISTENER (Safe Standalone Block)
# -----------------------------------------------------------------------------
heavy_advisory_html = widgets.HTML(layout=widgets.Layout(display="none"))

def check_heavy_runtime_advisories(_change=None):
    """Dynamically displays or hides the amber advisory banner based on active checks."""
    try:
        # If not running in 'full' mode, immediately hide and clear banner
        if getattr(exec_mode_dropdown, "value", "full") != "full":
            heavy_advisory_html.value = ""
            heavy_advisory_html.layout.display = "none"
            return
            
        heavy_active = []
        if "t2_cbs" in globals() and isinstance(t2_cbs, dict):
            if t2_cbs.get("distinct_count") and getattr(t2_cbs["distinct_count"], "value", False):
                heavy_active.append("Distinct Counts")
            if t2_cbs.get("is_candidate_pk") and getattr(t2_cbs["is_candidate_pk"], "value", False):
                heavy_active.append("Candidate PK Test")
            if t2_cbs.get("stddev") and getattr(t2_cbs["stddev"], "value", False):
                heavy_active.append("StdDev")
            if t2_cbs.get("percentiles") and getattr(t2_cbs["percentiles"], "value", False):
                heavy_active.append("Percentiles")
            if t2_cbs.get("duplicate_rows") and getattr(t2_cbs["duplicate_rows"], "value", False):
                heavy_active.append("Duplicate Rows Scan")
                
        if "t3_cbs" in globals() and isinstance(t3_cbs, dict):
            if t3_cbs.get("aggregate_checksum") and getattr(t3_cbs["aggregate_checksum"], "value", False):
                heavy_active.append("SHA-256 Parity Hashing")

        if heavy_active:
            heavy_advisory_html.value = alert_html(
                "amber",
                f"⏱️ <b>Heavy Runtime Advisory (Full Mode Active):</b> Selected check(s) require multi-column cluster shuffles: "
                f"<b>{', '.join(heavy_active)}</b>. Consider switching to <b>sample</b> mode or applying table-level overrides in <b>Section B</b>."
            )
            heavy_advisory_html.layout.display = ""
        else:
            heavy_advisory_html.value = ""
            heavy_advisory_html.layout.display = "none"
    except Exception:
        heavy_advisory_html.value = ""
        heavy_advisory_html.layout.display = "none"

# 1. Observe execution mode changes
exec_mode_dropdown.observe(check_heavy_runtime_advisories, names="value")

# 2. Observe ALL Tier 2 checkboxes (ensures unchecking ANY check immediately updates the banner)
if "t2_cbs" in globals() and isinstance(t2_cbs, dict):
    for cb in t2_cbs.values():
        cb.observe(check_heavy_runtime_advisories, names="value")

# 3. Observe ALL Tier 3 checkboxes
if "t3_cbs" in globals() and isinstance(t3_cbs, dict):
    for cb in t3_cbs.values():
        cb.observe(check_heavy_runtime_advisories, names="value")

# -----------------------------------------------------------------------------
# HEAVY RUNTIME ADVISORY DEFINITIONS (Must be defined OUTSIDE any VBox/List)
# -----------------------------------------------------------------------------
heavy_advisory_html = widgets.HTML()

def check_heavy_runtime_advisories():
    """Warns user if expensive cluster shuffles are enabled in FULL execution mode."""
    try:
        if exec_mode_dropdown.value != "full":
            heavy_advisory_html.value = ""
            return
            
        heavy_active = []
        if "t2_cbs" in globals() and isinstance(t2_cbs, dict):
            if t2_cbs.get("distinct_count") and getattr(t2_cbs["distinct_count"], "value", False):
                heavy_active.append("Distinct Counts")
            if t2_cbs.get("is_candidate_pk") and getattr(t2_cbs["is_candidate_pk"], "value", False):
                heavy_active.append("Candidate PK Test")
            if t2_cbs.get("percentiles") and getattr(t2_cbs["percentiles"], "value", False):
                heavy_active.append("Percentiles")
            if t2_cbs.get("duplicate_rows") and getattr(t2_cbs["duplicate_rows"], "value", False):
                heavy_active.append("Duplicate Rows Scan")
                
        if "t3_cbs" in globals() and isinstance(t3_cbs, dict):
            if t3_cbs.get("aggregate_checksum") and getattr(t3_cbs["aggregate_checksum"], "value", False):
                heavy_active.append("SHA-256 Parity Hashing")

        if heavy_active:
            heavy_advisory_html.value = alert_html(
                "amber",
                f"⏱️ <b>Heavy Runtime Advisory (Full Mode Active):</b> Selected checks require multi-column shuffles across all partitions: "
                f"<b>{', '.join(heavy_active)}</b>. Consider switching to <b>sample</b> mode or configuring table-level overrides in <b>Section B</b>."
            )
        else:
            heavy_advisory_html.value = ""
    except Exception:
        heavy_advisory_html.value = ""

exec_mode_dropdown.observe(lambda _: check_heavy_runtime_advisories(), names="value")
for k in ["distinct_count", "is_candidate_pk", "percentiles", "duplicate_rows"]:
    if k in t2_cbs:
        t2_cbs[k].observe(lambda _: check_heavy_runtime_advisories(), names="value")
if "aggregate_checksum" in t3_cbs:
    t3_cbs["aggregate_checksum"].observe(lambda _: check_heavy_runtime_advisories(), names="value")

# -----------------------------------------------------------------------------
# TAB 3 CONTAINER ASSEMBLY
# -----------------------------------------------------------------------------
tab3_policy = widgets.VBox([
    widgets.HTML("""
        <div class='dbx-section-title'>3. Step 3 — Extraction Policy & Profiling Depth</div>
        <p style='color:#475569; font-size:12.5px; margin-top:2px;'>
            Configure profiling depth, sampling boundaries, and column filtering rules. Hover over any <span class='info-badge' title='Informational guidance badge'>ℹ</span> badge for field guidance.
        </p>
    """),
    policy_checklist_output,
    widgets.HBox([btn_reset_defaults, btn_export_policy, policy_upload], layout=widgets.Layout(gap="10px")),
    widgets.HBox([policy_download_html, policy_import_status]),
    
    # --- SECTION A: GLOBAL BASELINE ---
    widgets.VBox([
        widgets.HTML("""
            <div style='background:#e0f2fe; border-left:4px solid #0284c7; padding:8px 12px; margin:8px 0;'>
                <b style='color:#0369a1; font-size:13px;'>SECTION A: Global Baseline Configuration (Applies to all tables)</b><br>
                <small style='color:#334155;'>Global sampling mode, timeout limits, column exclusion masks, and default tier checks.</small>
            </div>
        """),
        heavy_advisory_html,
        row_exec_mode,
        row_sample_limit,
        row_job_timeout,
        row_prefixes,
        row_suffixes,
        row_common_cols,
        widgets.HTML("<div style='margin:10px 0 4px 0;'><b>Baseline Check Matrix (Default for all in-scope tables):</b></div>"),
        master_tier_tabs
    ], layout=widgets.Layout(padding="12px", border="1px solid #cbd5e1", border_radius="8px", background="#f8fafc", margin="8px 0")),

    # --- SECTION B: OBJECT-SPECIFIC REFINEMENTS ---
    widgets.VBox([
        widgets.HTML("""
            <div style='background:#fef3c7; border-left:4px solid #d97706; padding:8px 12px; margin:8px 0;'>
                <b style='color:#92400e; font-size:13px;'>SECTION B: Object-Level Overrides & Refinements (Optional on-demand tuning)</b><br>
                <small style='color:#78350f;'>Override the baseline for designated tables (e.g. skip shuffles on giant fact tables or force SHA-256 parity on critical dimensions).</small>
            </div>
        """),
        customizer_box
    ], layout=widgets.Layout(padding="12px", border="1px solid #cbd5e1", border_radius="8px", background="#ffffff", margin="10px 0")),

    widgets.HTML("<hr style='margin:14px 0;'>"),
    widgets.HBox([btn_goto_extraction], layout=widgets.Layout(justify_content="flex-end"))
])

tab3_policy.add_class("dbx-card")

# -----------------------------------------------------------------------------
# 7. TAB 4 — 🚀 EXTRACTION ENGINE (Step 4)
# -----------------------------------------------------------------------------
# Primary Action Buttons
btn_start_extract = widgets.Button(
    description="🚀 Trigger Extraction", 
    button_style="primary", 
    icon="play", 
    disabled=False,  # MUST start explicitly enabled
    layout=widgets.Layout(width="180px", height="34px")
)

btn_cancel_job = widgets.Button(
    description="⏹️ Cancel Run", 
    button_style="danger", 
    disabled=True, 
    layout=widgets.Layout(width="130px", height="34px"),
    tooltip="Aborts the active running extraction job on Databricks."
)
btn_reset_run = widgets.Button(
    description="🔓 Unlock / Reset Trigger", 
    button_style="warning", 
    layout=widgets.Layout(width="190px", height="34px"),
    tooltip="Immediately resets the UI lock and allows you to re-trigger extraction after cancellation or errors."
)
btn_poll_status = widgets.Button(
    description="🔄 Refresh Status", 
    icon="refresh", 
    layout=widgets.Layout(width="150px", height="34px")
)
chk_auto_poll = widgets.Checkbox(
    value=False, 
    description="⚡ Auto-poll (5s)", 
    indent=False, 
    layout=widgets.Layout(width="140px")
)

# Benchmark Elements
btn_run_benchmark = widgets.Button(
    description="⚡ Benchmark & Estimate Duration", 
    button_style="info", 
    layout=widgets.Layout(width="260px", height="34px"),
    tooltip="Runs a 1,000-row micro-benchmark on the cluster to calculate calibrated execution time."
)
benchmark_output_html = widgets.HTML()

# Clean Collapsible Drawers
btn_toggle_recovery = widgets.Button(
    description="⚙️ Advanced / Resume Controls ▾", 
    layout=widgets.Layout(width="240px")
)
attach_run_input = widgets.Text(
    placeholder="Paste Databricks Run ID", 
    description="Resume Run ID:", 
    style={"description_width": "110px"},
    layout=widgets.Layout(width="280px")
)
btn_attach_run = widgets.Button(
    description="🔗 Re-attach", 
    button_style="info", 
    layout=widgets.Layout(width="110px")
)
btn_reset_run = widgets.Button(
    description="🔄 Reset State", 
    button_style="warning", 
    layout=widgets.Layout(width="130px")
)

recovery_box = widgets.HBox(
    [attach_run_input, btn_attach_run, btn_reset_run],
    layout=widgets.Layout(margin="6px 0", padding="8px", background="#f8fafc", border="1px dashed #cbd5e1", border_radius="6px", display="none")
)

def on_attach_run_clicked(_b):
    rid_raw = attach_run_input.value.strip()
    if not rid_raw:
        status_extract_html.value = alert_html("amber", "Please provide a valid Databricks Run ID to re-attach.")
        return
    
    h, t = host_input.value.strip(), pat_input.value.strip()
    if not h or not t:
        status_extract_html.value = alert_html("amber", "Host URL and Token are required in Tab 1 to query Run status.")
        return

    user_target = APP_STATE.get("user_name") or "unknown_user"
    archive_path = out_archive_input.value.strip() or f"/Workspace/Users/{user_target}/audit_metadata"
    
    run_id_val = int(rid_raw) if rid_raw.isdigit() else rid_raw
    clean_h = h.rstrip('/')
    
    APP_STATE["current_job"] = {
        "run_id": run_id_val,
        "sync_run_id": str(run_id_val),
        "host": h,
        "token": t,
        "life_cycle_state": "RUNNING",
        "result_state": None,
        "run_page_url": f"{clean_h}/#job/runs/{run_id_val}",
        "archive_path": archive_path,
        "start_time": time.time()
    }
    
    status_extract_html.value = alert_html("blue", f"🔗 Successfully re-attached to Run ID: <code>{run_id_val}</code>. Polling status...")
    on_poll_status_clicked()

btn_attach_run.on_click(on_attach_run_clicked)

def on_toggle_recovery_clicked(_b):
    if recovery_box.layout.display == "none":
        recovery_box.layout.display = ""
        btn_toggle_recovery.description = "⚙️ Advanced / Resume Controls ▴"
    else:
        recovery_box.layout.display = "none"
        btn_toggle_recovery.description = "⚙️ Advanced / Resume Controls ▾"

btn_toggle_recovery.on_click(on_toggle_recovery_clicked)

# Show / Hide Payload Toggle
btn_toggle_payload = widgets.Button(
    description="👁️ View Assembled Payload JSON ▾", 
    layout=widgets.Layout(width="260px", margin="4px 0")
)
config_preview_html = widgets.HTML(layout=widgets.Layout(display="none"))

def on_toggle_payload_clicked(_b):
    if config_preview_html.layout.display == "none":
        update_consolidated_preview()
        config_preview_html.layout.display = ""
        btn_toggle_payload.description = "🙈 Hide Assembled Payload JSON ▴"
    else:
        config_preview_html.layout.display = "none"
        btn_toggle_payload.description = "👁️ View Assembled Payload JSON ▾"

btn_toggle_payload.on_click(on_toggle_payload_clicked)

status_extract_html = widgets.HTML(alert_html("amber", "Extraction run not started yet."))
extract_checklist_card = widgets.HTML()
log_terminal_html = widgets.HTML("<div class='terminal-window' style='color:#64748b;'>Waiting for execution logs...</div>")

tab4_extract = widgets.VBox([
    widgets.HTML("""
        <div class='dbx-section-title'>4. Step 4 — Remote Metadata Extraction Engine</div>
        <p style='color:#475569; font-size:12.5px; margin-top:2px;'>
            Execute live extraction jobs on Databricks. Inspect execution throughput, stream cell logs, and download snapshot artifacts. Hover over <span class='info-badge' title='Informational guidance badge'>ℹ</span> badges for workflow explanations.
        </p>
    """),
    extract_checklist_card,
    
    # Benchmarking Panel (Completely Optional)
    widgets.VBox([
        widgets.HTML("""
            <div style='display:flex; align-items:center;'>
                <b>Pre-Execution Benchmarking & Sizing (Optional):</b>
                <span class='info-badge' title='OPTIONAL PRE-FLIGHT CHECK: Queries table descriptors and runs a micro-probe to estimate execution duration. You may skip this and trigger extraction directly.'>ℹ</span>
            </div>
        """),
        widgets.HBox([btn_run_benchmark], layout=widgets.Layout(margin="4px 0")),
        benchmark_output_html
    ], layout=widgets.Layout(padding="10px 14px", border="1px solid #e2e8f0", border_radius="8px", background="#ffffff", margin="6px 0 12px 0")),


    # Main Action Toolbar (Includes Unlock / Reset Trigger)
    widgets.HBox(
        [
            btn_start_extract, 
            btn_cancel_job, 
            btn_reset_run, 
            btn_poll_status, 
            chk_auto_poll,
            widgets.HTML("<span class='info-badge' title='Start launches the extractor via Databricks Jobs API. Cancel aborts the remote cluster job. Reset State clears any hung execution locks. Auto-poll refreshes progress every 5s.'>ℹ</span>")
        ],
        layout=widgets.Layout(align_items="center", gap="10px", margin="8px 0")
    ),

    # Collapsible Recovery Options
    btn_toggle_recovery,
    recovery_box,

    # Consolidated JSON Payload
    btn_toggle_payload,
    config_preview_html,

    # Status & Live Logs
    status_extract_html,
    widgets.HTML("<div style='margin-top:10px;'><b>Live Cell Logs & Execution Stream:</b></div>"),
    log_terminal_html,
    widgets.HTML("<hr style='margin:14px 0;'>"),
    widgets.HBox([btn_goto_explorer], layout=widgets.Layout(justify_content="flex-end"))
])
tab4_extract.add_class("dbx-card")

# -----------------------------------------------------------------------------
# 8. WORKFLOW & GATING LOGIC (Safe evaluation with tab references)
# -----------------------------------------------------------------------------
def get_assembled_config_payload():
    scope = get_scope_dict()
    policy = get_policy_dict()
    out_cat = out_cat_input.value.strip() or catalog_input.value.strip()
    out_sch = out_schema_input.value.strip() or DEFAULT_STORAGE_SCHEMA
    out_tbl = out_table_input.value.strip() or "extraction_results"
    
    # 1. Guarantee valid execution mode ('sample', 'full', or 'dry')
    raw_mode = exec_mode_dropdown.value or "sample"
    exec_mode = str(raw_mode).lower().strip()
    sample_limit = sample_limit_input.value if exec_mode == "sample" else None
    
    # 2. Extract baseline tier options safely
    t1_active = any(t1_cbs[k].value for k in t1_cbs) if "t1_cbs" in globals() else True
    t2_opts = {k: cb.value for k, cb in t2_cbs.items()} if "t2_cbs" in globals() else {
        "row_count": True, "null_count": True, "distinct_count": False,
        "is_candidate_pk": False, "min": True, "max": True, "avg": True,
        "stddev": False, "percentiles": False, "duplicate_rows": False
    }
    t2_active = any(t2_opts.values())
    t3_active = any(t3_cbs[k].value for k in t3_cbs) if "t3_cbs" in globals() else False

    # 3. Table overrides mapping
    tbl_overrides = policy.get("table_profiling_spec", {})
    
    return {
        "source": {
            "catalog": catalog_input.value.strip(),
            "schema": scope["schemas"][0] if scope["schemas"] else "",
            "schemas": scope["schemas"],
            "as_of_timestamp": scope["as_of_timestamp"]
        },
        "execution": {
            "mode": exec_mode,
            "sample_limit": sample_limit,
            "timeout_minutes": job_timeout_input.value or 60
        },
        "scope": {
            "included_table_types": scope["table_types"],
            "included_objects": scope["included_objects"]
        },
        "exclusions": {
            "excluded_objects": scope["excluded_objects"],
            "ignore_prefixes": policy["ignore_rules"]["prefixes"],
            "ignore_suffixes": policy["ignore_rules"]["suffixes"],
            "common_ignore_columns": policy["ignore_rules"]["common_columns"],
            "table_column_exclusions": scope["table_column_exclusions"]
        },
        "checks": {
            "enable_tier1_metadata": t1_active,
            "tier1_options": {k: cb.value for k, cb in t1_cbs.items()} if "t1_cbs" in globals() else {},
            "enable_tier2_statistics": t2_active,
            "tier2_options": t2_opts,
            "enable_tier3_data_content": t3_active,
            "tier3_options": {k: cb.value for k, cb in t3_cbs.items()} if "t3_cbs" in globals() else {},
            "table_overrides": tbl_overrides,
            "table_profiling_spec": tbl_overrides,
            "enable_udf_inventory": True,
            "enable_volume_inventory": True,
            "persist_row_level_hashes": False
        },
        "output": {
            "catalog": out_cat,
            "schema": out_sch,
            "results_table": out_tbl,
            "classification": classification_dropdown.value or "Confidential",
            "archive_base_path": out_archive_input.value.strip() or f"/Workspace/Users/{APP_STATE.get('user_name') or 'unknown_user'}/audit_metadata"
        }
    }

def update_consolidated_preview():
    if APP_STATE["scope_valid"]:
        payload = get_assembled_config_payload()
        formatted_json = json.dumps(payload, indent=2)
        config_preview_html.value = f"""
        <div style='margin-top:8px;'>
            <b>Assembled Extraction Specification (Resolved JSON Payload):</b>
            <div class='json-display'>{html.escape(formatted_json)}</div>
        </div>
        """
    else:
        config_preview_html.value = alert_html("amber", "Complete Step 1 (Environments) and Step 2 (Scope) to preview the assembled execution specification.")

def evaluate_environment_state():
    h = host_input.value.strip()
    t = pat_input.value.strip()
    nb = nb_path_input.value.strip()
    cid = cluster_id_input.value.strip()
    cat = catalog_input.value.strip()
    has_nb = bool(nb and nb != DEFAULT_NB_PROMPT and os.path.basename(nb).startswith(EXTRACTOR_PREFIX) and "gui" not in os.path.basename(nb).lower())
    
    chk_host_pat = bool(h and t)
    chk_nb = has_nb
    chk_cid = bool(cid)
    chk_probe = APP_STATE["catalog_probed"]
    
    ready = chk_host_pat and chk_nb and chk_cid and chk_probe
    APP_STATE["env_valid"] = ready
    
    env_checklist_output.value = f"""
    <div class='checklist-card'>
        <div style='font-weight:700; margin-bottom:6px;'>Step 1: Environment Prerequisites Checklist:</div>
        <div class='checklist-grid'>
            <div class='checklist-item'>{'✅' if chk_host_pat else '❌'} Workspace URL & PAT Token</div>
            <div class='checklist-item'>{'✅' if chk_nb else '❌'} Extractor Notebook Valid</div>
            <div class='checklist-item'>{'✅' if chk_cid else '❌'} Cluster ID Specified</div>
            <div class='checklist-item'>{'✅' if chk_probe else '❌'} Catalog Probed Successfully</div>
        </div>
    </div>
    """
    
    if "tab2_scope" in globals():
        if ready:
            tab2_scope.remove_class("dbx-card-disabled")
            btn_goto_scope.layout.display = ""
        else:
            tab2_scope.add_class("dbx-card-disabled")
            btn_goto_scope.layout.display = "none"
        
    evaluate_scope_state()

def evaluate_scope_state():
    has_schemas = has_user_selected_valid_schema()
    ready = bool(APP_STATE.get("env_valid") and has_schemas)
    APP_STATE["scope_valid"] = ready
    
    scope_checklist_output.value = f"""
    <div class='checklist-card'>
        <div style='font-weight:700; margin-bottom:6px;'>Step 2: Scope Prerequisites Checklist:</div>
        <div class='checklist-grid'>
            <div class='checklist-item'>{'✅' if APP_STATE.get('env_valid') else '❌'} Connection Established</div>
            <div class='checklist-item'>{'✅' if has_schemas else '❌'} Target Schema Selected</div>
        </div>
    </div>
    """
    
    policy_checklist_output.value = f"""
    <div class='checklist-card'>
        <div style='font-weight:700; margin-bottom:6px;'>Step 3: Extraction Policy Checklist:</div>
        <div class='checklist-grid'>
            <div class='checklist-item'>{'✅' if APP_STATE.get('env_valid') else '❌'} Connection Established</div>
            <div class='checklist-item'>{'✅' if has_schemas else '❌'} Target Schema Selected</div>
            <div class='checklist-item'>{'✅' if APP_STATE.get('policy_valid') else '❌'} Profiling Tiers Defined</div>
            <div class='checklist-item'>{'✅' if ready else '❌'} Scope Verification Passed</div>
        </div>
    </div>
    """
    
    h = host_input.value.strip()
    t = pat_input.value.strip()
    nb = nb_path_input.value.strip()
    cid = cluster_id_input.value.strip()
    has_nb = bool(nb and nb != DEFAULT_NB_PROMPT and os.path.basename(nb).startswith(EXTRACTOR_PREFIX) and "gui" not in os.path.basename(nb).lower())
    
    extract_checklist_card.value = f"""
    <div class='checklist-card'>
        <div style='font-weight:700; margin-bottom:6px;'>Step 4: Extraction Readiness Checklist:</div>
        <div class='checklist-grid'>
            <div class='checklist-item'>{'✅' if bool(h and t) else '❌'} URL & PAT Configured</div>
            <div class='checklist-item'>{'✅' if has_nb else '❌'} Extractor Designated</div>
            <div class='checklist-item'>{'✅' if bool(cid) else '❌'} Cluster Assigned</div>
            <div class='checklist-item'>{'✅' if APP_STATE.get('catalog_probed') else '❌'} Catalog Probed</div>
            <div class='checklist-item'>{'✅' if has_schemas else '❌'} Schemas Selected</div>
            <div class='checklist-item'>{'✅' if ready else '❌'} <b>Ready for Execution</b></div>
        </div>
    </div>
    """

    # 1. Clean container classes
    if "tab4_extract" in globals():
        tab4_extract.remove_class("dbx-tab-locked")
        tab4_extract.remove_class("dbx-card-disabled")
        if ready:
            btn_goto_policy.layout.display = ""
            btn_goto_extraction.disabled = False
            btn_goto_extraction.description = "👉 Step 3 Complete: Proceed to Extraction Engine ➔"
            btn_goto_extraction.button_style = "success"
            update_consolidated_preview()
        else:
            btn_goto_policy.layout.display = "none"
            btn_goto_extraction.disabled = True
            btn_goto_extraction.description = "🔒 Step 3 Locked: Complete Scope & Filters First"
            btn_goto_extraction.button_style = "warning"

    # Keep button permanently enabled so user can always trigger or click for validation errors
    current_job_state = APP_STATE.get("current_job", {}).get("life_cycle_state")
    if current_job_state in ("PENDING", "RUNNING"):
        btn_start_extract.disabled = True
        btn_start_extract.description = "⏳ Execution Active"
    else:
        btn_start_extract.disabled = False
        btn_start_extract.description = "🚀 Trigger Extraction"
        btn_start_extract.button_style = "primary"

def on_detect_clicked(_b):
    ctx = detect_this_workspace_context()
    cid = ctx.get("cluster_id") or ""
    cname = ctx.get("cluster_name") or "Standard Cluster"
    user = ctx.get("user_name") or ""
    APP_STATE["user_name"] = user
    detected_context_output.value = alert_html(
        "green" if cid else "amber",
        f"<b>Detected Context:</b> Cluster: <code>{cid} ({cname})</code> | Host: <code>{ctx.get('host')}</code> | User: <code>{user}</code>"
    )
    if ctx.get("host"): host_input.value = ctx["host"]
    if ctx.get("token"): pat_input.value = ctx["token"]
    if cid: cluster_id_input.value = cid
    cluster_name_input.value = str(cname)
    if user:
        user_archive_path = f"/Workspace/Users/{user}/audit_metadata"
        if not out_archive_input.value.strip():
            out_archive_input.placeholder = f"Default: {user_archive_path}"
        # Automatically point all snapshot browsers to the user's active audit folder
        if "explorer_browser" in globals() and explorer_browser.children[1].children[0].value in ("/Workspace/Users", ""):
            explorer_browser.children[1].children[0].value = user_archive_path
        if "browser_a" in globals() and browser_a.children[1].children[0].value in ("/Workspace/Users", ""):
            browser_a.children[1].children[0].value = user_archive_path
        if "browser_b" in globals() and browser_b.children[1].children[0].value in ("/Workspace/Users", ""):
            browser_b.children[1].children[0].value = user_archive_path

    mark_detect_completed()
    evaluate_environment_state()

btn_detect.on_click(on_detect_clicked)

def on_probe_clicked(_b):
    nb = nb_path_input.value.strip()
    if not nb or nb == DEFAULT_NB_PROMPT:
        catalog_probe_status.value = alert_html("red", "Please select a valid Extractor Notebook first.")
        return
    base = os.path.basename(nb)
    if "gui" in base.lower():
        catalog_probe_status.value = alert_html("red", "Cannot select GUI interface notebook as extractor.")
        return
    if not base.startswith(EXTRACTOR_PREFIX):
        catalog_probe_status.value = alert_html("red", f"Target notebook must start with <code>{EXTRACTOR_PREFIX}</code>")
        return
    cat = catalog_input.value.strip()
    res = probe_catalog_capabilities(cat)
    if res["accessible"]:
        APP_STATE["catalog_probed"] = True
        mark_probe_completed(True)
        catalog_probe_status.value = alert_html("green", f"✅ Catalog '<code>{cat}</code>' accessible! Unity Catalog: <b>{res['is_unity_catalog']}</b>.")
        on_refresh_schemas(None)
    else:
        APP_STATE["catalog_probed"] = False
        mark_probe_completed(False)
        catalog_probe_status.value = alert_html("red", f"Catalog probe failed: {res['error']}")
    evaluate_environment_state()

btn_probe_catalog.on_click(on_probe_clicked)

def on_refresh_schemas(_b):
    global RAW_DISCOVERED_SCHEMAS
    cat = catalog_input.value.strip()
    try:
        rows = spark.sql(f"SHOW SCHEMAS IN {cat}").collect()
        RAW_DISCOVERED_SCHEMAS = sorted({r[0] for r in rows})
        schema_filter_input.value = ""
        
        # Clear value first to avoid ipywidgets trait collisions
        schema_selector.value = ()
        if RAW_DISCOVERED_SCHEMAS:
            schema_selector.options = list(RAW_DISCOVERED_SCHEMAS)
            # DO NOT auto-select: Leave selection empty until explicitly chosen by user
            schema_selector.value = ()
            schema_status.value = alert_html("blue", f"Found {len(RAW_DISCOVERED_SCHEMAS)} schemas in <code>{cat}</code>. <b>Please select one or more schemas below to proceed.</b>")
        else:
            schema_selector.options = ["<No schemas found>"]
            schema_selector.value = ()
            schema_status.value = alert_html("amber", f"No schemas found in catalog <code>{cat}</code>.")
    except Exception as e:
        RAW_DISCOVERED_SCHEMAS = []
        schema_selector.value = ()
        schema_selector.options = ["<Schema discovery error>"]
        schema_status.value = alert_html("red", f"Schema discovery failed: {e}")
        
    evaluate_scope_state()
    if "refresh_matrix_grid" in globals():
        refresh_matrix_grid()
    if "refresh_customizer_tables" in globals():
        refresh_customizer_tables()

btn_refresh_schemas.on_click(on_refresh_schemas)

def on_schema_selection_updated(_change=None):
    evaluate_scope_state()
    # Explicitly guarantee trigger readiness updates on schema pick
    is_ready = bool(APP_STATE.get("env_valid") and has_user_selected_valid_schema())
    is_running = APP_STATE.get("current_job", {}).get("life_cycle_state") in ("PENDING", "RUNNING")
    btn_start_extract.disabled = (not is_ready) or is_running
    if is_ready and not is_running:
        btn_start_extract.button_style = "primary"

schema_selector.observe(on_schema_selection_updated, names="value")

def on_connection_field_change(change):
    """Resets catalog probe ONLY if connection host/token/cluster or catalog name changes."""
    # Prevent infinite event cycles if value hasn't actually altered
    if change.get("old") == change.get("new"):
        return
    APP_STATE["catalog_probed"] = False
    catalog_probe_status.value = alert_html("amber", "Catalog re-probe required after changing catalog or connection credentials.")
    evaluate_environment_state()

# Observe connection and catalog inputs ONLY (nb_path_input is intentionally excluded!)
for w in (host_input, pat_input, cluster_id_input, catalog_input):
    w.observe(on_connection_field_change, names="value")

def on_notebook_path_change(_change=None):
    """Validates notebook path WITHOUT touching catalog probe or capabilities."""
    evaluate_environment_state()

nb_path_input.observe(on_notebook_path_change, names="value")

def make_workspace_url(host, file_or_folder_path):
    """Generates direct clickable URLs into the Databricks Workspace UI."""
    if not file_or_folder_path:
        return "#"
    clean_path = file_or_folder_path.replace("/dbfs", "")
    return f"{host.rstrip('/')}/#workspace{clean_path}"

def read_json_no_cache(filepath):
    """Bypasses OS buffer cache on /Workspace virtual mount using low-level I/O."""
    try:
        fd = os.open(filepath, os.O_RDONLY)
        try:
            raw_bytes = os.read(fd, 1024 * 512) # Read up to 512KB
            return json.loads(raw_bytes.decode("utf-8"))
        finally:
            os.close(fd)
    except Exception:
        # Fallback to standard open if low-level descriptor fails
        try:
            with open(filepath, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            return None

def check_job_progress_file(host, token, run_id, archive_path, sync_run_id=None):
    """
    Reads live execution progress across root and run subdirectories, bypassing OS mount cache.
    """
    if not archive_path:
        return None

    norm_dir = normalize_path(archive_path)
    target_ids = [i for i in [sync_run_id, run_id] if i]

    # 1. Recursive scan for progress files inside run subfolders
    if os.path.isdir(norm_dir):
        try:
            candidate_files = []
            for root, _, files in os.walk(norm_dir):
                for f in files:
                    if f.startswith("_progress_") and f.endswith(".json"):
                        candidate_files.append(os.path.join(root, f))
            
            # Match on target run_id first
            for tid in target_ids:
                for cf in candidate_files:
                    if tid in cf:
                        data = read_json_no_cache(cf)
                        if data and data.get("recent_logs"):
                            return data

            if candidate_files:
                newest_file = max(candidate_files, key=os.path.getmtime)
                data = read_json_no_cache(newest_file)
                if data and data.get("recent_logs"):
                    return data
        except Exception:
            pass

    # 3. Direct Databricks REST API fetch (Guarantees zero-cache live updates)
    clean_workspace_path = archive_path.replace("/dbfs", "")
    for tid in target_ids:
        full_api_path = f"{clean_workspace_path}/_progress_{tid}.json"
        data, err = api_request(
            host, token, "/api/2.0/workspace/export", method="GET", payload={"path": full_api_path, "format": "SOURCE"}
        )
        if data and "content" in data:
            try:
                decoded = base64.b64decode(data["content"]).decode("utf-8")
                return json.loads(decoded)
            except Exception:
                pass

    return None

def on_start_extract_clicked(_b):
    # Require an explicit schema selection from the user
    if not schema_selector.value:
        status_extract_html.value = alert_html("red", "❌ <b>Prerequisite Missing:</b> No schema selected. Please select a schema in Step 2: Scope & Filters.")
        return
        
    h = host_input.value.strip()
    t = pat_input.value.strip()
    cid = cluster_id_input.value.strip()
    schemas = [s for s in schema_selector.value if s and not s.startswith("<") and not s.startswith("--")]

    if not (h and t):
        status_extract_html.value = alert_html("red", "❌ <b>Prerequisite Missing:</b> Databricks Host URL and PAT Token are required in Tab 1.")
        return
    if not cid:
        status_extract_html.value = alert_html("red", "❌ <b>Prerequisite Missing:</b> Execution Cluster ID is required in Tab 1.")
        return
    if not schemas:
        status_extract_html.value = alert_html("red", "❌ <b>Prerequisite Missing:</b> Please choose at least one Target Schema in Tab 2.")
        return

    current = APP_STATE.get("current_job", {})
    if current.get("life_cycle_state") in ("PENDING", "RUNNING"):
        status_extract_html.value = alert_html("amber", "⚠️ An extraction run is already in progress. Wait for completion or click <b>'Reset State'</b>.")
        return

    try:
        h, t = host_input.value.strip(), pat_input.value.strip()
        nb, cid = nb_path_input.value.strip(), cluster_id_input.value.strip()
        
        cfg = get_assembled_config_payload()
        current_payload_str = json.dumps(cfg, sort_keys=True)

        if APP_STATE.get("last_payload") == current_payload_str and current.get("result_state") == "SUCCESS":
            status_extract_html.value = alert_html("amber", "⚠️ This exact extraction configuration was already executed successfully. Modify your settings or click <b>'Reset / Unlock Trigger'</b> to re-run.")
            return

        # Verify cluster is not currently busy
        active_runs = check_active_cluster_runs(h, t, cid)
        if active_runs:
            status_extract_html.value = alert_html(
                "amber", 
                f"⚠️ <b>Cannot Trigger:</b> Run ID <code>{active_runs[0]['run_id']}</code> is currently active on this cluster. Wait for it to finish or cancel it in Databricks Workflows."
            )
            return

        # Lock UI to prevent double execution or modifying settings mid-run
        set_ui_locked(True)
        btn_start_extract.description = "⏳ Submitting Job..."
        btn_start_extract.button_style = "warning"


        # Generate a shared UUID so the GUI and validator use the exact same progress file
        sync_run_id = str(uuid.uuid4())
        cfg["execution"]["run_id"] = sync_run_id

        params = {
            "config_json": json.dumps(cfg),
            "target_schema": cfg["source"]["schema"],
            "run_id": sync_run_id
        }
        
        # Extract the user-defined timeout from the assembled policy config
        run_timeout_min = cfg.get("execution", {}).get("timeout_minutes", 60)
        rid, err = submit_notebook_run(h, t, nb, cid, params, timeout_minutes=run_timeout_min)
        
        if err:
            APP_STATE["current_job"] = {"run_id": None, "error": err}
            status_extract_html.value = alert_html("red", f"Launch error: {err}")
            set_ui_locked(False)
            btn_start_extract.description = "🚀 Trigger Extraction"
            btn_start_extract.button_style = "primary"
        else:
            # Fully qualified SSO-compatible URL directly into the Workflows Run viewer
            clean_h = h.rstrip('/')
            run_url = f"{clean_h}/#job/runs/{rid}"
            user_target = APP_STATE.get("user_name") or "unknown_user"
            archive_path = cfg.get("output", {}).get("archive_base_path") or f"/Workspace/Users/{user_target}/audit_metadata"

            APP_STATE["current_job"] = {
                "run_id": rid,
                "sync_run_id": sync_run_id,
                "host": h,
                "token": t,
                "life_cycle_state": "PENDING",
                "result_state": None,
                "run_page_url": run_url,
                "archive_path": archive_path,
                "start_time": time.time()
            }
            APP_STATE["last_payload"] = current_payload_str
            attach_run_input.value = str(rid)
            btn_start_extract.description = "⏳ Execution Active"
            btn_cancel_job.disabled = False
            btn_cancel_job.description = "⏹️ Cancel Run"

            status_extract_html.value = f"""
            <div class='dbx-alert alert-blue'>
                <div style='font-size:15px; margin-bottom:6px;'>
                    🚀 <b>Run Submitted Successfully:</b> Run ID <code>{rid}</code> (PENDING)
                </div>
                <div style='margin-bottom:6px;'>
                    🔗 <a href='{run_url}' target='_blank' style='color:#1d4ed8; font-weight:800; text-decoration:underline; font-size:13px;'>
                        Open Live Execution in Databricks Workflows ↗
                    </a>
                </div>
                <small style='color:#334155;'>Click <b>Refresh Status</b> (or toggle <b>Auto-poll</b>) to stream logs & live progress.</small>
            </div>
            """
            log_terminal_html.value = "<div class='terminal-window' style='color:#38bdf8;'>Job submitted. Initializing cluster and notebook...</div>"

    except Exception as e:
        btn_start_extract.disabled = False
        btn_start_extract.description = "🚀 Trigger Extraction"
        btn_start_extract.button_style = "primary"
        btn_cancel_job.disabled = True
        status_extract_html.value = alert_html("red", f"Unexpected submission error: {type(e).__name__}: {e}")

btn_start_extract.on_click(on_start_extract_clicked)

def on_cancel_job_clicked(_b):
    j = APP_STATE.get("current_job", {})
    rid = j.get("run_id")
    if not rid:
        status_extract_html.value = alert_html("amber", "No active run to cancel.")
        return
    btn_cancel_job.disabled = True
    btn_cancel_job.description = "⏳ Cancelling..."
    success, err = cancel_notebook_run(j["host"], j["token"], rid)
    
    # Immediately unlock UI and clear payload locks so user isn't stuck
    chk_auto_poll.value = False
    set_ui_locked(False)
    APP_STATE["last_payload"] = None
    btn_start_extract.disabled = False
    btn_start_extract.description = "🚀 Trigger Extraction"
    btn_start_extract.button_style = "primary"
    
    if success:
        j["life_cycle_state"] = "TERMINATED"
        j["result_state"] = "CANCELED"
        status_extract_html.value = alert_html("amber", f"🛑 Run ID <code>{rid}</code> was cancelled. UI controls unlocked — you may modify settings and re-trigger.")
        log_terminal_html.value = f"<div class='terminal-window' style='color:#f59e0b;'>[CANCELLED] Execution aborted by user for Run ID: {rid}</div>"
    else:
        status_extract_html.value = alert_html("red", f"Failed to cancel run: {err}. You can click '🔓 Unlock / Reset Trigger' to force-unlock the UI.")
        btn_cancel_job.disabled = False
        btn_cancel_job.description = "⏹️ Cancel Run"

btn_cancel_job.on_click(on_cancel_job_clicked)

def on_reset_run_clicked(_b=None):
    """Force-unlocks UI, clears active execution locks, and enables re-running."""
    chk_auto_poll.value = False
    APP_STATE["current_job"] = {}
    APP_STATE["last_payload"] = None
    
    # Remove any stuck CSS lock classes
    for t in [tab1_env, tab2_scope, tab3_policy, tab4_extract]:
        t.remove_class("dbx-tab-locked")
        t.remove_class("dbx-card-disabled")
        
    btn_start_extract.disabled = False
    btn_start_extract.description = "🚀 Trigger Extraction"
    btn_start_extract.button_style = "primary"
    btn_cancel_job.disabled = True
    btn_cancel_job.description = "⏹️ Cancel Run"
    
    status_extract_html.value = alert_html("green", "✅ Trigger force-unlocked. Ready to execute.")

btn_reset_run.on_click(on_reset_run_clicked)

def on_benchmark_clicked(_b):
    if not APP_STATE.get("scope_valid"):
        benchmark_output_html.value = alert_html("amber", "Complete Step 1 (Environments) and Step 2 (Scope) before running benchmark.")
        return

    cat = catalog_input.value.strip()
    schemas = [s for s in schema_selector.value if s != "Click 'Refresh Schemas'"]
    if not schemas:
        benchmark_output_html.value = alert_html("amber", "No schema selected.")
        return
    sch = schemas[0]
    h, t, cid = host_input.value.strip(), pat_input.value.strip(), cluster_id_input.value.strip()

    btn_run_benchmark.disabled = True
    btn_run_benchmark.description = "⏳ Probing Cluster..."
    benchmark_output_html.value = "<small style='color:#2563eb;'>Inspecting storage descriptors and running micro-benchmark...</small>"

    try:
        # 1. Check for active runs on cluster
        active_runs = check_active_cluster_runs(h, t, cid)
        active_banner = ""
        if active_runs:
            r0 = active_runs[0]
            active_banner = (
                f"<div class='dbx-alert alert-amber' style='margin-bottom:8px;'>"
                f"⚠️ <b>Active Job Detected:</b> Run ID <code>{r0['run_id']}</code> is currently running on this cluster "
                f"(User: {r0['creator']}). Concurrent runs will cause resource contention.</div>"
            )

        # 2. Correctly extract table names (Column 1 / tableName in SHOW TABLES)
        raw_tables = spark.sql(f"SHOW TABLES IN `{cat}`.`{sch}`").collect()
        tbls = []
        for r in raw_tables:
            is_temp = getattr(r, "isTemporary", False)
            if not is_temp:
                t_name = getattr(r, "tableName", None) or (r[1] if len(r) > 1 else None)
                if t_name:
                    tbls.append(t_name)

        if not tbls:
            benchmark_output_html.value = f"{active_banner}" + alert_html("amber", f"No tables found in `{cat}`.`{sch}` to benchmark.")
            return

        # Respect explicit allowlist if provided in Tab 2
        allowed_raw = parse_list_field(included_objects_in.value)
        target_tables = [t for t in tbls if t in allowed_raw] if allowed_raw else tbls
        sample_tbl = target_tables[0]

        # 3. Size and file stats across all in-scope tables (matches extractor's loop)
        total_bytes = 0
        total_files = 0
        for t_name in target_tables:
            try:
                detail_rows = spark.sql(f"DESCRIBE DETAIL `{cat}`.`{sch}`.`{t_name}`").collect()
                if detail_rows:
                    d = detail_rows[0].asDict()
                    total_bytes += d.get("sizeInBytes") or 0
                    total_files += d.get("numFiles") or 0
            except Exception:
                pass

        total_gb = total_bytes / (1024 ** 3)

        # 4. Micro-benchmark probe
        t0 = time.time()
        test_cnt = spark.sql(f"SELECT * FROM `{cat}`.`{sch}`.`{sample_tbl}` LIMIT 1000").count()
        duration = max(time.time() - t0, 0.05)
        rate = max(int(test_cnt / duration), 1000)

        # 5. Catalyst planning overhead + data scan formula (synchronized with extractor)
        mode = exec_mode_dropdown.value
        tbl_cnt = len(target_tables)

        # Detect active heavy runtime checks across baseline or table overrides
        heavy_active = []
        if "t2_cbs" in globals() and isinstance(t2_cbs, dict):
            if t2_cbs.get("distinct_count") and getattr(t2_cbs["distinct_count"], "value", False): heavy_active.append("Distinct Counts")
            if t2_cbs.get("is_candidate_pk") and getattr(t2_cbs["is_candidate_pk"], "value", False): heavy_active.append("Candidate PK Test")
            if t2_cbs.get("percentiles") and getattr(t2_cbs["percentiles"], "value", False): heavy_active.append("Percentiles")
            if t2_cbs.get("duplicate_rows") and getattr(t2_cbs["duplicate_rows"], "value", False): heavy_active.append("Duplicate Rows Scan")
        if "t3_cbs" in globals() and isinstance(t3_cbs, dict):
            if t3_cbs.get("aggregate_checksum") and getattr(t3_cbs["aggregate_checksum"], "value", False): heavy_active.append("SHA-256 Parity Hashing")

        has_heavy_checks = bool(heavy_active) and (mode != "dry")

        if has_heavy_checks and mode == "full":
            est_card_html = kpi_card("N/A (Disabled)", f"Est. Duration ({mode.upper()})")
            heavy_notice = alert_html(
                "amber",
                f"⏱️ <b>Duration Estimation Disabled:</b> Heavy runtime check(s) enabled: <b>{', '.join(heavy_active)}</b>. "
                "Because multi-column shuffles, hash aggregations, and distinct cardinalities depend on data distribution and skew, "
                "linear duration estimates are disabled to prevent misleading projections."
            )
        else:
            planning_overhead_sec = tbl_cnt * 2.5
            if mode == "dry":
                est_sec = planning_overhead_sec
            elif mode == "sample":
                est_sec = planning_overhead_sec + (tbl_cnt * 4.0)
            else:  # full mode with standard streaming checks
                est_sec = planning_overhead_sec + max((total_gb * 1024) / (rate * 0.04), tbl_cnt * 6.0)
            
            est_min = est_sec / 60.0
            est_card_html = kpi_card(f"~{est_min:.1f} min", f"Est. Duration ({mode.upper()})")
            heavy_notice = ""

        benchmark_output_html.value = f"""
        {active_banner}
        {heavy_notice}
        <div style='margin-top:6px; display:flex; gap:10px; flex-wrap:wrap;'>
            {kpi_card(f"{rate:,} rows/s", "Calibrated Throughput")}
            {kpi_card(f"{total_gb:.2f} GB ({total_files:,} files)", f"Total In-Scope ({tbl_cnt} Tables)")}
            {est_card_html}
        </div>
        """

    except Exception as e:
        benchmark_output_html.value = alert_html("red", f"Benchmark probe failed: {e}")
    finally:
        btn_run_benchmark.disabled = False
        btn_run_benchmark.description = "⚡ Benchmark & Estimate Duration"
        # Guarantee trigger extraction button is re-enabled if scope is ready
        if APP_STATE.get("scope_valid") and APP_STATE.get("current_job", {}).get("life_cycle_state") not in ("PENDING", "RUNNING"):
            btn_start_extract.disabled = False

btn_run_benchmark.on_click(on_benchmark_clicked)

def format_duration(sec):
    if sec <= 0:
        return "0s"
    m, s = divmod(sec, 60)
    h, m = divmod(m, 60)
    if h > 0:
        return f"{h}h {m}m {s}s"
    if m > 0:
        return f"{m}m {s}s"
    return f"{s}s"

def on_poll_status_clicked(_b=None):
    j = APP_STATE.get("current_job")
    if not j or not j.get("run_id"):
        status_extract_html.value = alert_html("amber", "No extraction run active.")
        return

    st, err = get_run_status(j["host"], j["token"], j["run_id"])
    if err:
        status_extract_html.value = alert_html("red", f"Status poll error: {err}")
        return

    j.update(st)
    res = st.get("result_state")
    life = st.get("life_cycle_state")
    # Ensure run_page_url uses the browser workspace host if available
    raw_url = j.get("run_page_url")
    if raw_url and j.get("host") and ("azuredatabricks.net" in raw_url or "databricks.com" in raw_url):
        # Prevent URL switching back to regional endpoint if host is customized
        url = raw_url
    else:
        url = f"{j['host'].rstrip('/')}/#job/runs/{j['run_id']}"

    
    # 1. Precise Duration (Locked to cluster lifecycle)
    actual_duration_sec = st.get("execution_duration_sec", 0)
    elapsed_str = format_duration(actual_duration_sec)

    # 2. Check live progress marker file and Databricks API output
    prog_info = check_job_progress_file(j["host"], j["token"], j["run_id"], j.get("archive_path"), sync_run_id=j.get("sync_run_id"))
    progress_html = ""
    artifacts = {}

    if prog_info:
        cur_tbl = prog_info.get("current_table", "Initializing...")
        cur_idx = prog_info.get("current_index", 0)
        tot_tbls = prog_info.get("total_tables", 0)
        pct = prog_info.get("percent", 0.0)
        artifacts = prog_info.get("artifacts", {})

        logs = prog_info.get("recent_logs", [])
        if logs:
            raw_text = chr(10).join(logs)
            # Only re-render DOM and trigger scroll if log content actually changed
            if APP_STATE.get("last_rendered_terminal_logs") != raw_text:
                APP_STATE["last_rendered_terminal_logs"] = raw_text
                terminal_id = f"term_{int(time.time() * 1000)}"
                log_terminal_html.value = f"""
                <div id='{terminal_id}' class='terminal-window'>{html.escape(raw_text)}<img src='data:image/gif;base64,R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7' style='display:none;' onload='var p=document.getElementById("{terminal_id}"); if(p){{p.scrollTop=p.scrollHeight;}}' onerror='var p=document.getElementById("{terminal_id}"); if(p){{p.scrollTop=p.scrollHeight;}}'/></div>
                """

        tbl_str = f"Table {cur_idx} of {tot_tbls}: <code>{cur_tbl}</code>" if tot_tbls > 0 else f"Phase: <code>{cur_tbl}</code>"

        progress_html = f"""
        <div style='margin-top:10px; margin-bottom:8px;'>
            <div style='display:flex; justify-content:space-between; font-size:12px; margin-bottom:4px; font-weight:600;'>
                <span>{tbl_str}</span>
                <span>{pct}%</span>
            </div>
            <div style='background:#cbd5e1; border-radius:6px; height:14px; overflow:hidden;'>
                <div style='background:#2563eb; width:{max(pct, 5)}%; height:100%; transition:width 0.4s ease;'></div>
            </div>
        </div>
        """
    elif life == "RUNNING":
        log_terminal_html.value = f"<div class='terminal-window' style='color:#38bdf8;'>[{elapsed_str}] Cluster running: Executing Tier 0 Scope discovery & inventory scans...</div>"

    # 3. If API returned direct notebook trace/error, display it in the console terminal
    api_logs = st.get("api_output_logs")
    if api_logs and (not prog_info or res in ("FAILED", "INTERNAL_ERROR")):
        color = "#f87171" if (res in ("FAILED", "INTERNAL_ERROR") or "EXCEPTION" in api_logs) else "#38bdf8"
        log_terminal_html.value = f"<div class='terminal-window' style='color:{color};'>{html.escape(api_logs)}</div>"
        
    # 4. Handle Termination States
    is_done = st.get("is_finished") or (res in ("SUCCESS", "FAILED", "CANCELED"))
    if is_done:
        chk_auto_poll.value = False
        set_ui_locked(False)
        btn_cancel_job.description = "⏹️ Cancel Run"
        btn_start_extract.description = "🚀 Trigger Extraction"
        btn_start_extract.button_style = "primary"


    cls = "alert-green" if res == "SUCCESS" else ("alert-red" if (res == "FAILED" or life == "INTERNAL_ERROR") else "alert-blue")
    
    post_completion_html = ""
    if res == "SUCCESS":
        run_dir = artifacts.get("run_dir") or j.get("archive_path")
        full_json = artifacts.get("full_archive_path")

        # Automatically populate the new Snapshot Explorer with this completed run
        if full_json and os.path.isfile(normalize_path(full_json)):
            try:
                load_explorer_snapshot(normalize_path(full_json))
            except Exception:
                pass

        
        dir_url = make_workspace_url(j["host"], run_dir)
        json_url = make_workspace_url(j["host"], full_json)

        full_json_link = f"""<div>
            📄 <b>Consolidated Full JSON:</b> 
            <a href='{json_url}' target='_blank' class='artifact-link'>
                {html.escape(str(full_json))} ↗
            </a>
        </div>""" if full_json else ""

        post_completion_html = f"""
        <div class='artifact-link-card'>
            <div style='font-size:14px; font-weight:800; color:#166534; margin-bottom:6px;'>
                🎉 Extraction Completed in {elapsed_str}! Output Artifacts:
            </div>
            <div>
                📁 <b>Output Folder:</b> 
                <a href='{dir_url}' target='_blank' class='artifact-link'>
                    {html.escape(str(run_dir))} ↗
                </a>
            </div>
            {full_json_link}
        </div>
        """

    status_extract_html.value = f"""
    <div class='dbx-alert {cls}'>
        <div style='font-size:14px; margin-bottom:4px;'>
            Run <b>{j['run_id']}</b>: <b>{life}</b> {f'— <b>{res}</b>' if res else ''} | ⏱️ Execution Duration: <b>{elapsed_str}</b>
        </div>
        <div style='margin-bottom:6px;'>
            🔗 <a href='{url}' target='_blank' style='color:#1e40af; font-weight:700; text-decoration:underline;'>
                Open Live Execution in Databricks Workflows ↗
            </a>
        </div>
        {progress_html}
        {f"<div style='margin-top:6px; color:#991b1b; font-size:12px;'><b>Details:</b> {html.escape(st['state_message'])}</div>" if (res == 'FAILED' or life in ('SKIPPED', 'INTERNAL_ERROR')) else ''}
        {post_completion_html}
    </div>
    """

btn_poll_status.on_click(on_poll_status_clicked)

# Reset Button Handler
def on_reset_run_clicked(_b):
    APP_STATE["current_job"] = {}
    APP_STATE["last_payload"] = None
    btn_start_extract.disabled = False
    btn_start_extract.description = "🚀 Trigger Extraction"
    btn_start_extract.button_style = "primary"
    chk_auto_poll.value = False
    status_extract_html.value = alert_html("amber", "Extraction controls reset. Ready for a new execution.")

btn_reset_run.on_click(on_reset_run_clicked)

# Auto-Poll Background Loop
def handle_auto_poll(change):
    if not change.get("new"):
        return
    import threading
    def poll_worker():
        while chk_auto_poll.value:
            on_poll_status_clicked()
            j = APP_STATE.get("current_job", {})
            if j.get("life_cycle_state") in ("TERMINATED", "SKIPPED") or j.get("result_state") in ("SUCCESS", "FAILED"):
                break
            time.sleep(5)
    thread = threading.Thread(target=poll_worker, daemon=True)
    thread.start()

chk_auto_poll.observe(handle_auto_poll, names="value")
# =============================================================================
# TAB 5 — 🔎 SINGLE SNAPSHOT EXPLORER
# =============================================================================
EXPLORER_STATE = {"snapshot": None, "tables": []}

# Initial default path matching the other browsers
default_archive_dir = f"/Workspace/Users/{APP_STATE.get('user_name') or 'unknown_user'}/audit_metadata" if APP_STATE.get("user_name") else "/Workspace/Users"

explorer_browser = make_file_browser(
    "Select Extraction Snapshot to Inspect (Artifacts / Full Archive)", 
    default_archive_dir, 
    lambda p: load_explorer_snapshot(p)
)
# Match layout styling with full card width
explorer_browser.layout.width = "820px"
explorer_browser.children[2].layout.width = "780px"  # file_dropdown
explorer_browser.children[1].children[0].layout.width = "580px"  # path_input

explorer_header_html = widgets.HTML("<div class='dbx-alert alert-blue'>Select an extraction JSON file above to inspect its metadata and statistical profile.</div>")

table_filter_input = widgets.Text(
    placeholder="🔍 Filter tables...",
    description="Search Table:",
    style={"description_width": "100px"},
    layout=widgets.Layout(width="280px")
)

table_dropdown = widgets.Dropdown(
    options=["<Load snapshot first>"],
    description="Select Table:",
    style={"description_width": "100px"},
    layout=widgets.Layout(width="380px")
)

tbl_out_schema = widgets.Output()
tbl_out_stats = widgets.Output()
tbl_out_storage = widgets.Output()
tbl_out_security = widgets.Output()
tbl_out_raw = widgets.Output()

explorer_subtabs = widgets.Tab(children=[tbl_out_schema, tbl_out_stats, tbl_out_storage, tbl_out_security, tbl_out_raw])
for idx, name in enumerate(["📋 Schema & Columns", "📊 Data Profile & Stats", "⚙️ Storage & Protocol", "🔒 Security & Tags", "📦 Raw JSON & Hash"]):
    explorer_subtabs.set_title(idx, name)

def load_explorer_snapshot(filepath):
    if not os.path.isfile(filepath):
        return
    try:
        with open(filepath, "r", encoding="utf-8") as f:
            snap = json.load(f)
        EXPLORER_STATE["snapshot"] = snap
        
        meta = snap.get("run_metadata") or {}
        t1 = snap.get("tier1_table_metadata") or {}
        tables = sorted(list(t1.keys()))
        EXPLORER_STATE["tables"] = tables

        # Render Header KPI & Meta Box
        catalog = meta.get("catalog", "N/A")
        schema = meta.get("schema", "N/A")
        mode = str(meta.get("execution_mode", "N/A")).upper()
        env = meta.get("environment_label", "N/A")
        run_id = meta.get("run_id", "N/A")
        started = meta.get("started_at", "N/A")
        caps = meta.get("catalog_capabilities") or {}
        is_uc = "Yes (Unity Catalog)" if caps.get("is_unity_catalog") else "No (Legacy Metastore)"

        explorer_header_html.value = f"""
        <div class='explorer-meta-grid'>
            <div class='explorer-meta-box'><div class='val'>{catalog}.{schema}</div><div class='lbl'>Catalog & Schema</div></div>
            <div class='explorer-meta-box'><div class='val'>{len(tables)} Tables</div><div class='lbl'>Total Profiled Objects</div></div>
            <div class='explorer-meta-box'><div class='val'>{mode}</div><div class='lbl'>Execution Mode</div></div>
            <div class='explorer-meta-box'><div class='val'>{is_uc}</div><div class='lbl'>Metastore Type</div></div>
        </div>
        <div style='font-size:11.5px; color:#64748b; margin-top:2px;'>
            <b>Run ID:</b> <code>{run_id}</code> | <b>Environment:</b> {env} | <b>Timestamp:</b> {started}
        </div>
        """

        table_dropdown.options = tables if tables else ["<No tables found in snapshot>"]
        if tables:
            table_dropdown.value = tables[0]
            render_selected_table_details(tables[0])
    except Exception as e:
        explorer_header_html.value = alert_html("red", f"Failed to load snapshot: {e}")

def on_table_filter_query(change):
    q = (change.get("new") or "").strip().lower()
    all_tbls = EXPLORER_STATE["tables"]
    if not all_tbls:
        return
    filtered = [t for t in all_tbls if q in t.lower()] if q else all_tbls
    table_dropdown.options = filtered if filtered else ["<No matching tables>"]
    if filtered:
        table_dropdown.value = filtered[0]
        render_selected_table_details(filtered[0])

table_filter_input.observe(on_table_filter_query, names="value")

def on_table_selected(change):
    sel = change.get("new")
    if sel and not sel.startswith("<"):
        render_selected_table_details(sel)

table_dropdown.observe(on_table_selected, names="value")

def render_selected_table_details(table_name):
    snap = EXPLORER_STATE["snapshot"]
    if not snap:
        return

    meta = snap.get("tier1_table_metadata", {}).get(table_name, {})
    stats = snap.get("tier2_statistics", {}).get(table_name) or {}
    fp = snap.get("tier3_data_content", {}).get(table_name) or {}

    # 1. Sub-Tab: Schema & Columns
    cols_dict = meta.get("columns", {})
    summary = meta.get("column_summary") or {}
    total_c = summary.get("total_column_count", len(cols_dict))
    inc_c = summary.get("included_column_count", len(cols_dict))
    exc_cols = summary.get("excluded_columns", [])

    schema_rows = []
    for cname, cinfo in cols_dict.items():
        null_badge = "<span style='color:#dc2626; font-weight:700;'>NO</span>" if not cinfo.get("nullable") else "<span style='color:#16a34a;'>YES</span>"
        schema_rows.append(f"""
        <tr>
            <td><b>{cinfo.get('ordinal_position', '-')}</b></td>
            <td style='font-family:monospace; font-weight:700; color:#1e3a8a;'>{cname}</td>
            <td style='font-family:monospace; color:#0369a1;'>{cinfo.get('data_type')}</td>
            <td>{null_badge}</td>
            <td style='color:#64748b;'>{cinfo.get('comment') or '-'}</td>
        </tr>
        """)

    schema_html = f"""
    <div style='margin-bottom:8px; font-size:12px;'>
        <b>Column Coverage:</b> {inc_c} profiled / {total_c} total ({len(exc_cols)} excluded via rules).
        {f"<div style='margin-top:4px;'><small><b>Excluded Columns:</b> <code>{', '.join(exc_cols)}</code></small></div>" if exc_cols else ""}
    </div>
    <table class='dbx-diff'>
        <thead><tr><th>#</th><th>Column Name</th><th>Data Type</th><th>Nullable</th><th>Comment</th></tr></thead>
        <tbody>{''.join(schema_rows)}</tbody>
    </table>
    """
    with tbl_out_schema:
        clear_output(); display(HTML(schema_html))

    # 2. Sub-Tab: Data Profile & Stats
    if not stats or not stats.get("column_profiles"):
        stats_html = "<div class='dbx-alert alert-amber'>No Tier 2 statistical profile available for this table (Execution mode was likely 'dry' or Tier 2 was disabled).</div>"
    else:
        rc = stats.get("row_count", 0)
        dups = stats.get("duplicate_rows") or {}
        dup_str = f"{dups.get('duplicate_extra_rows', 0):,} extra rows" if dups else "Not evaluated"
        
        stat_rows = []
        for col, p in stats.get("column_profiles", {}).items():
            pk_badge = " <span class='badge-pass'>PK CANDIDATE</span>" if p.get("is_candidate_pk") else ""
            const_badge = " <span class='badge-omitted'>CONSTANT</span>" if p.get("is_constant") else ""
            empty_badge = " <span class='badge-fail'>100% EMPTY</span>" if p.get("is_empty") else ""
            
            null_cnt = p.get("null_count")
            null_pct = f" ({p.get('null_percentage')}%)" if p.get("null_percentage") is not None else ""
            
            top3 = p.get("top_frequent_values") or []
            top3_str = ", ".join([f"'{t.get('item')}': {t.get('count')}" for t in top3]) if top3 else "-"
            
            stat_rows.append(f"""
            <tr>
                <td style='font-family:monospace; font-weight:700;'>{col}{pk_badge}{const_badge}{empty_badge}</td>
                <td>{p.get('type_category', '-')}</td>
                <td>{null_cnt:,}{null_pct}</td>
                <td>{p.get('distinct_count', '-')}</td>
                <td style='font-family:monospace;'>{p.get('min', '-')}</td>
                <td style='font-family:monospace;'>{p.get('max', '-')}</td>
                <td>{p.get('avg', '-')}</td>
                <td style='font-size:11px; color:#475569;'>{top3_str}</td>
            </tr>
            """)

        stats_html = f"""
        <div style='display:flex; gap:10px; margin-bottom:8px;'>
            {kpi_card(f"{rc:,}", "Total Table Rows")}
            {kpi_card(len(stats.get('column_profiles', {})), "Columns Profiled")}
            {kpi_card(dup_str, "Duplicate Rows")}
        </div>
        <table class='dbx-diff'>
            <thead><tr><th>Column</th><th>Category</th><th>Nulls</th><th>Distinct</th><th>Min</th><th>Max</th><th>Avg</th><th>Top Frequent (Top 3)</th></tr></thead>
            <tbody>{''.join(stat_rows)}</tbody>
        </table>
        """
    with tbl_out_stats:
        clear_output(); display(HTML(stats_html))

    # 3. Sub-Tab: Storage & Engine Details
    tdetail = meta.get("table_detail", {}).get("value") or {}
    tprops = meta.get("table_properties", {}).get("value") or {}
    eng = tdetail.get("engine_and_encoding") or {}

    prop_chips = "".join([f"<span class='prop-badge'>{k}={v}</span>" for k, v in tprops.items() if not k.startswith("delta.constraints.")])

    no_props_msg = "<small style='color:#64748b;'>No custom TBLPROPERTIES found.</small>"
    props_rendered = prop_chips if prop_chips else no_props_msg

    storage_html = f"""
    <div style='display:grid; grid-template-columns: 1fr 1fr; gap:12px; margin-bottom:12px;'>
        <div class='checklist-card'>
            <b>Engine & File Specifications:</b><br>
            • <b>Format:</b> {tdetail.get('format', 'delta')}<br>
            • <b>Location:</b> <code>{tdetail.get('location', '-')}</code><br>
            • <b>Partition Columns:</b> {eng.get('partitionColumns') or 'None'}<br>
            • <b>Clustering Columns:</b> {eng.get('clusteringColumns') or 'None'}<br>
            • <b>Protocol Reader/Writer:</b> v{eng.get('minReaderVersion', '-')}/v{eng.get('minWriterVersion', '-')}
        </div>
        <div class='checklist-card'>
            <b>Delta Lake Engine Features:</b><br>
            • <b>Deletion Vectors:</b> {'✅ Enabled' if eng.get('has_deletion_vectors') else '❌ Disabled'}<br>
            • <b>Change Data Feed (CDF):</b> {'✅ Enabled' if eng.get('has_change_data_feed') else '❌ Disabled'}<br>
            • <b>Column Mapping Mode:</b> <code>{eng.get('column_mapping_mode', 'none')}</code><br>
            • <b>Files & Size:</b> {tdetail.get('numFiles', '-')} files ({round((tdetail.get('sizeInBytes') or 0)/(1024**2), 2)} MB)
        </div>
    </div>
    <b>Table Properties (TBLPROPERTIES):</b>
    <div style='margin-top:6px; line-height:1.6;'>{props_rendered}</div>
    """

    with tbl_out_storage:
        clear_output(); display(HTML(storage_html))

    # 4. Sub-Tab: Security, Grants & Constraints
    grants = meta.get("grants", {}).get("value") or []
    tags = meta.get("tags", {}).get("value") or {}
    cons = meta.get("table_constraints", {}).get("value") or {}
    check_cons = cons.get("check_constraints", {})

    grant_rows = "".join([f"<tr><td>{g.get('Principal', '-')}</td><td><b>{g.get('ActionType', '-')}</b></td><td>{g.get('ObjectType', '-')}</td></tr>" for g in grants]) if isinstance(grants, list) and grants else ""
    table_tags = tags.get("table_tags", []) if isinstance(tags, dict) else []
    tag_chips = "".join([f"<span class='badge-pass' style='margin:2px;'>🏷️ {t.get('tag_name')}={t.get('tag_value')}</span>" for t in table_tags]) if isinstance(table_tags, list) else "None"

    # Pre-evaluate strings to prevent backslashes and nested quotes inside f-string brackets
    if check_cons:
        cons_rendered = ", ".join([f"<code>{k} ({v})</code>" for k, v in check_cons.items()])
    else:
        cons_rendered = "<small style='color:#64748b;'>None declared.</small>"

    if grant_rows:
        grants_rendered = f"<table class='dbx-diff'><thead><tr><th>Principal</th><th>Privilege</th><th>Scope</th></tr></thead><tbody>{grant_rows}</tbody></table>"
    else:
        grants_rendered = "<div class='dbx-alert alert-amber' style='font-size:12px;'>No Table ACL grants recorded (or Table Access Control disabled on cluster).</div>"

    security_html = f"""
    <div style='margin-bottom:10px;'>
        <b>Catalog Tags (Unity Catalog):</b> {tag_chips}
    </div>
    <div style='margin-bottom:10px;'>
        <b>Delta CHECK Constraints:</b> {cons_rendered}
    </div>
    <b>Table Access Grants (SHOW GRANTS):</b>
    {grants_rendered}
    """

    with tbl_out_security:
        clear_output(); display(HTML(security_html))

    # 5. Sub-Tab: Raw JSON & Hash
    hash_val = fp.get("aggregate_checksum")
    fp_mode = fp.get("mode", "N/A")
    fp_rows = fp.get("row_count", 0)

    clean_table_json = json.dumps({
        "table_name": table_name,
        "metadata": meta,
        "statistics": stats,
        "fingerprint": fp
    }, indent=2, default=str)

    raw_html = f"""
    <div style='display:flex; gap:10px; margin-bottom:8px;'>
        {kpi_card(f"{hash_val if hash_val is not None else 'Not Computed'}", "Cryptographic SHA-256 Fingerprint")}
        {kpi_card(fp_mode.upper(), "Fingerprint Mode")}
        {kpi_card(f"{fp_rows:,}", "Rows Evaluated in Hash")}
    </div>
    <b>Full Extracted JSON Object:</b>
    <div class='json-display' style='max-height:360px;'>{html.escape(clean_table_json)}</div>
    """
    with tbl_out_raw:
        clear_output(); display(HTML(raw_html))

tab5_explorer = widgets.VBox([
    widgets.HTML("""
        <div class='dbx-section-title'>5. Step 5 — Snapshot Inspection & Single-Run Explorer</div>
        <p style='color:#475569; font-size:12.5px; margin-top:2px;'>
            Inspect completed run JSON files. Drill into column datatypes, statistical distribution metrics, Delta protocol flags, and cryptographic checksums. Hover over <span class='info-badge' title='Informational guidance badge'>ℹ</span> badges for help.
        </p>
    """),
    explorer_browser,
    explorer_header_html,
    widgets.HBox([
        table_filter_input, 
        table_dropdown,
        widgets.HTML("<span class='info-badge' title='Filter and select profiled tables from the loaded snapshot. Sub-tabs below display full column schemas, null rates, candidate PKs, storage protocol flags, and SHA-256 hashes.'>ℹ</span>")
    ], layout=widgets.Layout(margin="6px 0", align_items="center")),
    explorer_subtabs,
    widgets.HTML("<hr style='margin:14px 0;'>"),
    widgets.HBox([btn_goto_diff], layout=widgets.Layout(justify_content="flex-end"))
])

tab5_explorer.add_class("dbx-card")

# -----------------------------------------------------------------------------
# 9. TAB 6 — ⚖️ DIFFERENTIAL COMPARISON (Step 6)
# -----------------------------------------------------------------------------
def on_snapshot_loaded(key, filepath):
    if not os.path.isfile(filepath):
        return
    try:
        with open(filepath, "r", encoding="utf-8") as f:
            APP_STATE["snapshots"][key] = json.load(f)
        evaluate_comparison_readiness()
    except Exception as e:
        comparison_kpis.value = alert_html("red", f"Failed to parse snapshot {key}: {e}")

# Default snapshot browsers to the active user's audit metadata directory
default_archive_dir = f"/Workspace/Users/{APP_STATE.get('user_name') or 'unknown_user'}/audit_metadata" if APP_STATE.get("user_name") else "/Workspace/Users"

# Re-use the global robust browser with uniform layout styling
browser_a = make_file_browser(
    "Snapshot A (Baseline / Legacy Metastore)", 
    default_archive_dir, 
    lambda p: on_snapshot_loaded("a", p)
)
browser_b = make_file_browser(
    "Snapshot B (Target / Unity Catalog)", 
    default_archive_dir, 
    lambda p: on_snapshot_loaded("b", p)
)

# Set matching responsive card widths for dual display
browser_a.layout.width = "49%"
browser_b.layout.width = "49%"
browser_a.children[1].children[0].layout.width = "260px"  # path_input
browser_b.children[1].children[0].layout.width = "260px"
browser_a.children[2].layout.width = "100%"               # file_dropdown
browser_b.children[2].layout.width = "100%"

val_tolerance_input = widgets.FloatText(
    value=0.0, description="Tolerance (%):", 
    style={"description_width": "110px"}, layout=widgets.Layout(width="210px"),
    tooltip="Numeric allowable drift before flagging MISMATCH."
)

filter_view_dropdown = widgets.Dropdown(
    options=[
        ("🔍 Show All Evaluated Checks", "ALL"),
        ("🚨 Show Mismatches Only (Failures)", "MISMATCH"),
        ("⚠️ Show Omitted / Missing Checks Only", "OMITTED"),
        ("✅ Show Exact Matches Only (Pass)", "MATCH")
    ],
    value="ALL", description="View Filter:", 
    style={"description_width": "90px"}, layout=widgets.Layout(width="310px")
)

btn_run_comparison = widgets.Button(
    description="⚖️ Execute Comparison", 
    button_style="success", 
    icon="balance-scale",
    layout=widgets.Layout(width="220px", height="34px"), 
    disabled=True
)

btn_export_csv = widgets.HTML()
config_preflight_html = widgets.HTML()
comparison_kpis = widgets.HTML()

# Use standard HTML containers instead of raw Output streams to prevent Databricks 'commandMetadata' stdout warnings
diff_out_tier0 = widgets.HTML("<p style='color:#64748b; padding:12px;'>Load dual snapshots and click 'Execute Comparison'.</p>")
diff_out_tier1 = widgets.HTML("<p style='color:#64748b; padding:12px;'>Load dual snapshots and click 'Execute Comparison'.</p>")
diff_out_tier2 = widgets.HTML("<p style='color:#64748b; padding:12px;'>Load dual snapshots and click 'Execute Comparison'.</p>")
diff_out_tier3 = widgets.HTML("<p style='color:#64748b; padding:12px;'>Load dual snapshots and click 'Execute Comparison'.</p>")

diff_subtabs = widgets.Tab(children=[diff_out_tier0, diff_out_tier1, diff_out_tier2, diff_out_tier3])

for idx, name in enumerate(["Tier 0 (Scope)", "Tier 1 (DDL & Schema)", "Tier 2 (Stats & Metrics)", "Tier 3 (SHA-256 Parity)"]):
    diff_subtabs.set_title(idx, name)

DIFF_CACHE = {"t0": None, "t1": None, "t2": None, "t3": None}

def evaluate_comparison_readiness():
    s1, s2 = APP_STATE["snapshots"]["a"], APP_STATE["snapshots"]["b"]
    if s1 and s2:
        btn_run_comparison.disabled = False
        comparison_kpis.value = alert_html("blue", "Dual snapshots loaded. Ready for differential comparison.")

def render_badge(status):
    if status == "MATCH":
        return "<span class='badge-pass'>✓ PASS</span>"
    elif status == "MISMATCH":
        return "<span class='badge-fail'>✕ MISMATCH</span>"
    elif status in ("OMITTED", "MISSING"):
        return "<span class='badge-omitted'>⚠ OMITTED</span>"
    return "<span class='badge-na'>- N/A</span>"

def render_enhanced_diff_table(df, columns):
    filter_val = filter_view_dropdown.value
    if df.empty:
        return "<p style='color:#64748b; padding:12px;'>No assertions recorded for this tier.</p>"

    filtered_df = df
    if filter_val == "MISMATCH":
        filtered_df = df[df["Result"] == "MISMATCH"]
    elif filter_val == "OMITTED":
        filtered_df = df[df["Result"].isin(["OMITTED", "MISSING"])]
    elif filter_val == "MATCH":
        filtered_df = df[df["Result"] == "MATCH"]

    if filtered_df.empty:
        return f"<div class='dbx-alert alert-blue' style='font-size:12px;'>No records found matching filter: <b>{filter_val}</b></div>"

    html_out = ["<table class='dbx-diff'><thead><tr>"]
    for c in columns:
        html_out.append(f"<th>{c}</th>")
    html_out.append("</tr></thead><tbody>")

    for _, r in filtered_df.iterrows():
        res = r.get("Result")
        row_cls = "row-mismatch" if res == "MISMATCH" else ("row-omitted" if res in ("OMITTED", "MISSING") else "row-match")
        html_out.append(f"<tr class='{row_cls}'>")
        
        for c in columns:
            val = r.get(c, "")
            if c == "Result":
                html_out.append(f"<td>{render_badge(val)}</td>")
            elif c in ("Snapshot A", "Snapshot A Type", "Snapshot A (Baseline)"):
                html_out.append(f"<td style='color:#1e3a8a; font-weight:600;'>{html.escape(str(val))}</td>")
            elif c in ("Snapshot B", "Snapshot B Type", "Snapshot B (Target)"):
                color = "#991b1b" if res == "MISMATCH" else "#166534"
                html_out.append(f"<td style='color:{color}; font-weight:600;'>{html.escape(str(val))}</td>")
            else:
                html_out.append(f"<td>{html.escape(str(val))}</td>")
        html_out.append("</tr>")
        
    html_out.append("</tbody></table>")
    return "".join(html_out)

def make_csv_button(df, filename, label):
    raw_csv = df.to_csv(index=False)
    b64 = base64.b64encode(raw_csv.encode()).decode()
    return f"""<div style='margin-bottom:8px;'><a class='btn-dl' download='{filename}' href='data:text/csv;charset=utf-8;base64,{b64}'>{label}</a></div>"""

def re_render_views():
    def get_tier_html(df, filename, label, columns):
        if df is not None and not df.empty:
            btn_html = make_csv_button(df, filename, label)
            tbl_html = render_enhanced_diff_table(df, columns)
            return btn_html + tbl_html
        return "<div class='dbx-alert alert-blue' style='font-size:12px;'>This tier was not evaluated in the loaded snapshots. No CSV export available.</div>"

    if DIFF_CACHE["t0"] is not None:
        diff_out_tier0.value = get_tier_html(DIFF_CACHE["t0"], "tier0_scope_reconciliation.csv", "📥 Download Tier 0 Scope CSV", ["Table", "Snapshot A (Baseline)", "Snapshot B (Target)", "Result"])

    if DIFF_CACHE["t1"] is not None:
        diff_out_tier1.value = get_tier_html(DIFF_CACHE["t1"], "tier1_ddl_reconciliation.csv", "📥 Download Tier 1 DDL CSV", ["Table", "Column", "Snapshot A Type", "Snapshot B Type", "Result"])

    if DIFF_CACHE["t2"] is not None:
        diff_out_tier2.value = get_tier_html(DIFF_CACHE["t2"], "tier2_statistics_reconciliation.csv", "📥 Download Tier 2 Stats CSV", ["Table", "Metric", "Snapshot A", "Snapshot B", "Deviation %", "Result"])

    if DIFF_CACHE["t3"] is not None:
        diff_out_tier3.value = get_tier_html(DIFF_CACHE["t3"], "tier3_parity_reconciliation.csv", "📥 Download Tier 3 Parity CSV", ["Table", "Snapshot A SHA-256", "Snapshot B SHA-256", "Result"])

filter_view_dropdown.observe(lambda _: re_render_views(), names="value")

def render_preflight_banner(s1, s2):
    m1 = s1.get("run_metadata") or {}
    m2 = s2.get("run_metadata") or {}
    return f"""
    <div class='config-compare-card'>
        <div style='font-weight:700; color:#1e293b; font-size:13px;'>📋 Pre-Flight Comparison: Snapshot Metadata & Coverage Parity</div>
        <div class='config-compare-grid'>
            <div>
                <b>Snapshot A (Baseline):</b><br>
                • Run ID: <code>{str(m1.get('run_id', 'N/A'))[:8]}...</code> | Env: <code>{m1.get('environment_label', 'N/A')}</code><br>
                • Catalog/Schema: <code>{m1.get('catalog', 'N/A')}.{m1.get('schema', 'N/A')}</code><br>
                • Mode: <b>{str(m1.get('execution_mode', 'full')).upper()}</b> (Limit: {m1.get('sample_limit') or 'None'})<br>
                • As-Of Timestamp: <code>{m1.get('as_of_timestamp') or 'Head (Latest)'}</code>
            </div>
            <div>
                <b>Snapshot B (Target):</b><br>
                • Run ID: <code>{str(m2.get('run_id', 'N/A'))[:8]}...</code> | Env: <code>{m2.get('environment_label', 'N/A')}</code><br>
                • Catalog/Schema: <code>{m2.get('catalog', 'N/A')}.{m2.get('schema', 'N/A')}</code><br>
                • Mode: <b>{str(m2.get('execution_mode', 'full')).upper()}</b> (Limit: {m2.get('sample_limit') or 'None'})<br>
                • As-Of Timestamp: <code>{m2.get('as_of_timestamp') or 'Head (Latest)'}</code>
            </div>
        </div>
    </div>
    """

def execute_diff_comparison(_b):
    s1 = APP_STATE["snapshots"]["a"]
    s2 = APP_STATE["snapshots"]["b"]
    tol = val_tolerance_input.value / 100.0

    config_preflight_html.value = render_preflight_banner(s1, s2)

    # 1. Tier 0: Scope
    t0_1 = s1.get("tier0_scope", {})
    t0_2 = s2.get("tier0_scope", {})
    all_t0 = sorted(set(t0_1.keys()) | set(t0_2.keys()))
    t0_rows = []

    def get_decision(scope_obj, t):
        if t not in scope_obj: return "MISSING"
        entry = scope_obj[t]
        if isinstance(entry, dict):
            return entry.get("decision") or entry.get("value", {}).get("decision", "INCLUDED")
        return "INCLUDED"

    for t in all_t0:
        d1 = get_decision(t0_1, t)
        d2 = get_decision(t0_2, t)
        if d1 == "MISSING" or d2 == "MISSING":
            status = "OMITTED"
        elif d1 == d2:
            status = "MATCH"
        else:
            status = "MISMATCH"

        t0_rows.append({
            "Table": t,
            "Snapshot A (Baseline)": d1,
            "Snapshot B (Target)": d2,
            "Result": status
        })
    DIFF_CACHE["t0"] = pd.DataFrame(t0_rows)

    # 2. Tier 1: Schema
    t1_1 = s1.get("tier1_table_metadata", {})
    t1_2 = s2.get("tier1_table_metadata", {})
    t1_rows = []
    
    all_tables_t1 = sorted(set(t1_1.keys()) | set(t1_2.keys()))
    for t in all_tables_t1:
        cols_1 = t1_1.get(t, {}).get("columns", {})
        cols_2 = t1_2.get(t, {}).get("columns", {})
        all_cols = sorted(set(cols_1.keys()) | set(cols_2.keys()))
        
        for col in all_cols:
            c1, c2 = cols_1.get(col), cols_2.get(col)
            if c1 is None or c2 is None:
                status = "OMITTED"
                d1_str = f"{c1.get('data_type')} (NULL:{c1.get('nullable')})" if c1 else "MISSING"
                d2_str = f"{c2.get('data_type')} (NULL:{c2.get('nullable')})" if c2 else "MISSING"
            else:
                d1, d2 = c1.get("data_type"), c2.get("data_type")
                n1, n2 = c1.get("nullable"), c2.get("nullable")
                match = (d1 == d2) and (n1 == n2)
                status = "MATCH" if match else "MISMATCH"
                d1_str = f"{d1} (NULL:{n1})"
                d2_str = f"{d2} (NULL:{n2})"

            t1_rows.append({
                "Table": t, "Column": col,
                "Snapshot A Type": d1_str,
                "Snapshot B Type": d2_str,
                "Result": status
            })
    DIFF_CACHE["t1"] = pd.DataFrame(t1_rows) if t1_rows else pd.DataFrame(columns=["Table", "Column", "Snapshot A Type", "Snapshot B Type", "Result"])

    # 3. Tier 2: Statistics
    t2_1 = s1.get("tier2_statistics", {})
    t2_2 = s2.get("tier2_statistics", {})
    t2_rows = []

    for t in sorted(set(t2_1.keys()) | set(t2_2.keys())):
        s1_tbl = t2_1.get(t)
        s2_tbl = t2_2.get(t)

        if s1_tbl is None or s2_tbl is None:
            t2_rows.append({
                "Table": t, "Metric": "ALL_STATISTICS",
                "Snapshot A": "EVALUATED" if s1_tbl else "OMITTED",
                "Snapshot B": "EVALUATED" if s2_tbl else "OMITTED",
                "Deviation %": "N/A", "Result": "OMITTED"
            })
            continue

        rc1, rc2 = s1_tbl.get("row_count"), s2_tbl.get("row_count")
        if rc1 is not None or rc2 is not None:
            if rc1 is None or rc2 is None:
                res, dev = "OMITTED", "N/A"
            else:
                diff = abs(rc1 - rc2)
                denom = max(rc1, rc2) or 1
                pct = diff / denom
                res = "MATCH" if pct <= tol else "MISMATCH"
                dev = f"{round(pct * 100, 3)}%"
            t2_rows.append({
                "Table": t, "Metric": "row_count",
                "Snapshot A": rc1 if rc1 is not None else "NOT_PROFILED",
                "Snapshot B": rc2 if rc2 is not None else "NOT_PROFILED",
                "Deviation %": dev, "Result": res
            })

        p1 = s1_tbl.get("column_profiles", {})
        p2 = s2_tbl.get("column_profiles", {})
        for col in sorted(set(p1.keys()) | set(p2.keys())):
            cp1 = p1.get(col)
            cp2 = p2.get(col)
            
            for m in ["null_count", "distinct_count", "min", "max", "avg"]:
                v1 = cp1.get(m) if cp1 else None
                v2 = cp2.get(m) if cp2 else None

                if v1 is None and v2 is None:
                    continue
                elif v1 is None or v2 is None:
                    t2_rows.append({
                        "Table": t, "Metric": f"{col}.{m}",
                        "Snapshot A": str(v1) if v1 is not None else "OMITTED",
                        "Snapshot B": str(v2) if v2 is not None else "OMITTED",
                        "Deviation %": "N/A", "Result": "OMITTED"
                    })
                else:
                    if isinstance(v1, (int, float)) and isinstance(v2, (int, float)):
                        d = abs(v1 - v2)
                        denom = max(abs(v1), abs(v2)) or 1
                        diff_pct = d / denom
                        match = diff_pct <= tol
                        dev_str = f"{round(diff_pct * 100, 3)}%"
                    else:
                        match = (str(v1) == str(v2))
                        dev_str = "0.0%" if match else "N/A"

                    t2_rows.append({
                        "Table": t, "Metric": f"{col}.{m}",
                        "Snapshot A": v1, "Snapshot B": v2,
                        "Deviation %": dev_str, "Result": "MATCH" if match else "MISMATCH"
                    })
    DIFF_CACHE["t2"] = pd.DataFrame(t2_rows) if t2_rows else pd.DataFrame(columns=["Table", "Metric", "Snapshot A", "Snapshot B", "Deviation %", "Result"])

    # 4. Tier 3: Hashes
    t3_1 = s1.get("tier3_data_content", {})
    t3_2 = s2.get("tier3_data_content", {})
    t3_rows = []
    
    for t in sorted(set(t3_1.keys()) | set(t3_2.keys())):
        o1 = t3_1.get(t) or {}
        o2 = t3_2.get(t) or {}
        # Support both wrapped and unwrapped JSON structures
        h1 = o1.get("aggregate_checksum") or o1.get("data_fingerprint", {}).get("value", {}).get("aggregate_checksum")
        h2 = o2.get("aggregate_checksum") or o2.get("data_fingerprint", {}).get("value", {}).get("aggregate_checksum")

        if h1 is None or h2 is None:
            res = "OMITTED"
        elif h1 == h2 and bool(h1):
            res = "MATCH"
        else:
            res = "MISMATCH"

        t3_rows.append({
            "Table": t,
            "Snapshot A SHA-256": h1 or "NOT_CALCULATED",
            "Snapshot B SHA-256": h2 or "NOT_CALCULATED",
            "Result": res
        })
    DIFF_CACHE["t3"] = pd.DataFrame(t3_rows) if t3_rows else pd.DataFrame(columns=["Table", "Snapshot A SHA-256", "Snapshot B SHA-256", "Result"])

    re_render_views()

    # 5. KPIs & Bar
    all_results = pd.concat([
        DIFF_CACHE["t0"]["Result"],
        DIFF_CACHE["t1"]["Result"],
        DIFF_CACHE["t2"]["Result"],
        DIFF_CACHE["t3"]["Result"]
    ])
    
    total = len(all_results)
    pass_cnt = (all_results == "MATCH").sum()
    fail_cnt = (all_results == "MISMATCH").sum()
    omit_cnt = (all_results.isin(["OMITTED", "MISSING"])).sum()

    pass_pct = round((pass_cnt / total * 100), 1) if total > 0 else 0
    fail_pct = round((fail_cnt / total * 100), 1) if total > 0 else 0
    omit_pct = round((omit_cnt / total * 100), 1) if total > 0 else 0

    comparison_kpis.value = f"""
    <div class='kpi-container'>
        <div class='kpi-box'><div class='num' style='color:#1e293b;'>{total:,}</div><div class='lbl'>Total Assertions</div></div>
        <div class='kpi-box'><div class='num' style='color:#16a34a;'>{pass_cnt:,} <small style='font-size:13px;'>({pass_pct}%)</small></div><div class='lbl'>Passed Checks</div></div>
        <div class='kpi-box'><div class='num' style='color:#dc2626;'>{fail_cnt:,} <small style='font-size:13px;'>({fail_pct}%)</small></div><div class='lbl'>Mismatches (Drift)</div></div>
        <div class='kpi-box'><div class='num' style='color:#d97706;'>{omit_cnt:,} <small style='font-size:13px;'>({omit_pct}%)</small></div><div class='lbl'>Omitted / Skipped</div></div>
    </div>
    <div class='health-bar-container' title='Pass: {pass_pct}% | Mismatch: {fail_pct}% | Omitted: {omit_pct}%'>
        <div class='health-bar-pass' style='width:{pass_pct}%;'></div>
        <div class='health-bar-fail' style='width:{fail_pct}%;'></div>
        <div class='health-bar-omitted' style='width:{omit_pct}%;'></div>
    </div>
    """

    # -------------------------------------------------------------------------
    # CLEAN PER-TIER EXPORT (Zero Unused / NaN Columns)
    # -------------------------------------------------------------------------
    # Generate dedicated, clean CSV strings for each tier
    csv_t0 = DIFF_CACHE["t0"].to_csv(index=False)
    csv_t1 = DIFF_CACHE["t1"].to_csv(index=False)
    csv_t2 = DIFF_CACHE["t2"].to_csv(index=False)
    csv_t3 = DIFF_CACHE["t3"].to_csv(index=False)

    # -------------------------------------------------------------------------
    # CONDITIONAL PER-TIER EXPORT (Packages ONLY active, evaluated tiers)
    # -------------------------------------------------------------------------
    tier_files = {}

    if DIFF_CACHE["t0"] is not None and not DIFF_CACHE["t0"].empty:
        tier_files["tier0_scope_reconciliation.csv"] = DIFF_CACHE["t0"].to_csv(index=False)

    if DIFF_CACHE["t1"] is not None and not DIFF_CACHE["t1"].empty:
        tier_files["tier1_ddl_reconciliation.csv"] = DIFF_CACHE["t1"].to_csv(index=False)

    if DIFF_CACHE["t2"] is not None and not DIFF_CACHE["t2"].empty:
        tier_files["tier2_statistics_reconciliation.csv"] = DIFF_CACHE["t2"].to_csv(index=False)

    if DIFF_CACHE["t3"] is not None and not DIFF_CACHE["t3"].empty:
        tier_files["tier3_parity_reconciliation.csv"] = DIFF_CACHE["t3"].to_csv(index=False)

    if tier_files:
        btn_export_csv.value = make_zip_download_button(
            tier_files, 
            "migration_reconciliation_audit_by_tier.zip", 
            f"📥 Export Audit Reports ({len(tier_files)} Tiers Active - ZIP)"
        )
    else:
        btn_export_csv.value = "<small style='color:#64748b;'>No evaluated tiers to export.</small>"


btn_run_comparison.on_click(execute_diff_comparison)

# Reassemble Tab 6 Layout (Clean side-by-side browsers with full navigation buttons)
tab5_diff = widgets.VBox([
    widgets.HTML("""
        <div class='dbx-section-title'>6. Step 6 — Differential Reconciliation & Parity Audit Engine</div>
        <p style='color:#475569; font-size:12.5px; margin-top:2px;'>
            Compare dual snapshots (e.g. Baseline Metastore vs. Target Unity Catalog). Performs automated cross-table parity verification across Tiers 0–3 with exportable CSV audit reports. Hover over <span class='info-badge' title='Informational guidance badge'>ℹ</span> badges for guidance.
        </p>
    """),
    widgets.HTML("""
        <div style='display:flex; align-items:center; margin-bottom:4px;'>
            <b>Dual Snapshot Selectors:</b>
            <span class='info-badge' title='Select Snapshot A (typically Legacy Hive Metastore baseline) and Snapshot B (target Unity Catalog or post-migration environment) for side-by-side reconciliation.'>ℹ</span>
        </div>
    """),
    widgets.HBox([browser_a, browser_b], layout=widgets.Layout(justify_content="space-between", margin="4px 0")),
    widgets.HBox([
        val_tolerance_input, 
        filter_view_dropdown, 
        btn_run_comparison, 
        btn_export_csv,
        widgets.HTML("<span class='info-badge' title='Tolerance (%): Maximum allowable drift for numeric metrics before flagging MISMATCH (e.g. 0.0% for exact match). View Filter toggles between All assertions, Mismatches only, Omitted, or Matches.'>ℹ</span>")
    ], layout=widgets.Layout(align_items="center", gap="10px", margin="8px 0")),
    config_preflight_html,
    comparison_kpis,
    diff_subtabs
])

tab5_diff.add_class("dbx-card")

# -----------------------------------------------------------------------------
# 10. ROOT TAB CONTAINER & INTER-TAB NAVIGATION
# -----------------------------------------------------------------------------
root_tabs = widgets.Tab(children=[tab0_home, tab1_env, tab2_scope, tab3_policy, tab4_extract, tab5_explorer, tab5_diff])
root_tabs.set_title(0, "🏠 Home & Presets")
root_tabs.set_title(1, "🔌 Environments")
root_tabs.set_title(2, "🎯 Scope & Filters")
root_tabs.set_title(3, "📐 Extraction Policy")
root_tabs.set_title(4, "🚀 Extraction Engine")
root_tabs.set_title(5, "🔎 Snapshot Explorer")
root_tabs.set_title(6, "⚖️ Differential Comparison")

def on_goto_policy_clicked(_b):
    setattr(root_tabs, "selected_index", 3)
    if "refresh_customizer_tables" in globals():
        refresh_customizer_tables()
    if "render_active_overrides_display" in globals():
        render_active_overrides_display()


# Seamless Step-by-Step Navigation Callbacks
def on_start_journey_clicked(_b=None):
    # 1. Re-evaluate environment to ensure prerequisites are validated
    evaluate_environment_state()

    # 2. If environment is fully connected and probed, unlock Tab 2 and jump straight there
    if APP_STATE.get("env_valid"):
        tab2_scope.remove_class("dbx-card-disabled")
        tab2_scope.remove_class("dbx-tab-locked")
        setattr(root_tabs, "selected_index", 2)
    else:
        # Fallback to Step 1 if credentials/cluster still need user input
        setattr(root_tabs, "selected_index", 1)

btn_start_journey.on_click(on_start_journey_clicked)

btn_goto_scope.on_click(lambda _: setattr(root_tabs, "selected_index", 2))

btn_goto_policy.on_click(on_goto_policy_clicked)
def on_goto_extraction_clicked(_b=None):
    setattr(root_tabs, "selected_index", 4)
    # Re-evaluate extraction readiness immediately upon entering Tab 4
    if "evaluate_scope_state" in globals():
        evaluate_scope_state()
    # Guarantee trigger is unlocked if prerequisites are satisfied (irrespective of benchmarking)
    is_ready = bool(APP_STATE.get("env_valid") and APP_STATE.get("scope_valid"))
    is_running = APP_STATE.get("current_job", {}).get("life_cycle_state") in ("PENDING", "RUNNING")
    btn_start_extract.disabled = (not is_ready) or is_running

btn_goto_extraction.on_click(on_goto_extraction_clicked)

btn_goto_explorer.on_click(lambda _: setattr(root_tabs, "selected_index", 5))
btn_goto_diff.on_click(lambda _: setattr(root_tabs, "selected_index", 6))

def on_tab_selection_changed(change):
    # Index 4 corresponds to Tab 4 (Extraction Engine)
    if change.get("new") == 4:
        evaluate_scope_state()

root_tabs.observe(on_tab_selection_changed, names="selected_index")

app_header = widgets.HTML(f"""
<div class='header-container'>
    {DATABRICKS_SVG_LINK}
    <div>
        <h2 style='margin:0; color:#1e293b; font-size:20px; font-weight:800;'>Databricks Metadata Extraction & Comparison Utility</h2>
        <small style='color:#64748b;'>Cross-platform catalog metadata extraction, profiling, and differential reconciliation</small>
    </div>
</div>
""")

app = widgets.VBox([
    GLOBAL_CSS,
    app_header,
    root_tabs
])

# Re-render JSON preview immediately whenever ANY setting or timeout changes
def on_any_config_changed(_change):
    if config_preview_html.layout.display != "none":
        update_consolidated_preview()

job_timeout_input.observe(on_any_config_changed, names="value")
exec_mode_dropdown.observe(on_any_config_changed, names="value")
sample_limit_input.observe(on_any_config_changed, names="value")
classification_dropdown.observe(on_any_config_changed, names="value")
out_cat_input.observe(on_any_config_changed, names="value")
out_schema_input.observe(on_any_config_changed, names="value")
out_table_input.observe(on_any_config_changed, names="value")
out_archive_input.observe(on_any_config_changed, names="value")


# Initialize optimal defaults & checklists safely
# =============================================================================
# ZERO-CLICK AUTOMATED INITIALIZATION
# Runs detection and catalog probe automatically without requiring user clicks
# =============================================================================
def auto_initialize_workspace_connection():
    # 1. Apply Recommended Full Mode Defaults
    apply_recommended_defaults()
    
    # 2. Automatically query runtime workspace context
    ctx = detect_this_workspace_context()
    cid = ctx.get("cluster_id") or ""
    cname = ctx.get("cluster_name") or "Databricks Cluster"
    user = ctx.get("user_name") or ""
    host = ctx.get("host") or ""
    token = ctx.get("token") or ""
    cur_nb = ctx.get("notebook_path") or ""

    APP_STATE["user_name"] = user

    if host: host_input.value = host
    if token: pat_input.value = token
    if cid: cluster_id_input.value = cid
    cluster_name_input.value = str(cname)

    # 3. Auto-discover the extractor notebook in user or shared workspace
    discovered_nb = auto_discover_extractor_notebook(host, token, user, cur_nb)
    nb_path_input.value = discovered_nb

    # Set user metadata path defaults
    if user:
        user_archive_path = f"/Workspace/Users/{user}/audit_metadata"
        if not out_archive_input.value.strip():
            out_archive_input.placeholder = f"Default: {user_archive_path}"

    # 4. Auto-probe catalog immediately if cluster and notebook are resolved
    cat = catalog_input.value.strip() or "hive_metastore"
    catalog_input.value = cat
    
    if host and token and cid:
        res = probe_catalog_capabilities(cat)
        if res.get("accessible"):
            APP_STATE["catalog_probed"] = True
            mark_detect_completed()
            mark_probe_completed(True)
            detected_context_output.value = alert_html(
                "green",
                f"✅ <b>Workspace Connected & Auto-Calibrated:</b> Cluster <code>{cid} ({cname})</code> | "
                f"Catalog <code>{cat}</code> (Unity Catalog: <b>{res['is_unity_catalog']}</b>) | "
                f"User: <code>{user}</code>"
            )
            catalog_probe_status.value = alert_html("green", f"✅ Catalog '<code>{cat}</code>' probed and accessible.")
            # Unlock Tab 2 (Scope & Filters) immediately since environment is verified
            if "tab2_scope" in globals():
                tab2_scope.remove_class("dbx-card-disabled")
                tab2_scope.remove_class("dbx-tab-locked")
            # Automatically retrieve schemas
            on_refresh_schemas(None)
        else:
            APP_STATE["catalog_probed"] = False
            detected_context_output.value = alert_html(
                "amber",
                f"⚠️ Connected to cluster <code>{cid}</code>, but catalog '<code>{cat}</code>' could not be auto-probed: {res.get('error')}. Verify permissions or change catalog."
            )
    else:
        detected_context_output.value = alert_html(
            "amber",
            "⚠️ Auto-detection incomplete. Please review Host URL, Token, and Cluster ID in Tab 1."
        )

    evaluate_environment_state()
    evaluate_scope_state()

# Display interface
display(app)

# Initialize
try:
    auto_initialize_workspace_connection()
except Exception:
    pass

# Ensure button is active and ready
btn_start_extract.disabled = False
btn_start_extract.button_style = "primary"