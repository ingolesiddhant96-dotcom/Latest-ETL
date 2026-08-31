"""
Generic ETL Validation Framework
=================================

A reusable, config-driven engine for validating ETL loads between a source
(landing) table and a target (warehouse/dimension) table in Azure SQL.

Design goals
------------
1. One engine, many tables  -> all table-specific detail lives in a JSON
   config file, not in code. Adding a new table = adding a config block.
2. No secrets in source     -> connection info comes from environment
   variables (or Key Vault in prod), never hardcoded.
3. Fails loudly             -> the script returns a non-zero exit code
   when any validation fails, so it can gate a pipeline (ADF / Airflow /
   cron / Azure Function).
4. Auditable                -> every run writes a timestamped HTML report
   and a timestamped checkpoint, so history isn't overwritten.
5. DRY                      -> every check is a thin declarative entry
   that goes through one generic "run + evaluate + record" path.

Usage
-----
    python etl_validation_framework.py --config config.json
    python etl_validation_framework.py --config config.json --table DimAdmApplicationTraveller

Environment variables expected (see config.json "connection" section):
    ETL_SQL_SERVER, ETL_SQL_DATABASE, ETL_SQL_USER (for interactive AD auth)
    -- or --
    ETL_SQL_CLIENT_ID / ETL_SQL_CLIENT_SECRET / ETL_SQL_TENANT_ID (service principal, for scheduled runs)
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import webbrowser
import sys
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Callable
from urllib.parse import quote_plus
from dataclasses import field
import pandas as pd
information_schema: pd.DataFrame = field(default_factory=pd.DataFrame)
import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

# Pipeline status checking (Azure Data Factory) is optional - the framework
# still works for pure data validation if these packages aren't installed
# or pipeline_monitoring isn't enabled in config.
try:
    from azure.identity import DefaultAzureCredential
    from azure.mgmt.datafactory import DataFactoryManagementClient
    from azure.mgmt.datafactory.models import RunFilterParameters
    _ADF_SDK_AVAILABLE = True
except ImportError:
    _ADF_SDK_AVAILABLE = False

from datetime import timedelta

# =====================================================================
# LOGGING
# =====================================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("etl_validator")


# =====================================================================
# DATA MODEL
# =====================================================================

@dataclass
class CheckResult:
    validation: str
    status: str          # "PASS" | "FAIL" | "ERROR"
    value: Any
    remarks: str

    def as_dict(self) -> dict:
        return {
            "Validation": self.validation,
            "Status": self.status,
            "Value": str(self.value),
            "Remarks": self.remarks,
        }


@dataclass
class TableRunReport:
    table_name: str
    schema_name: str
    started_at: datetime = field(default_factory=datetime.now)
    finished_at: datetime | None = None
    results: list[CheckResult] = field(default_factory=list)
    # NEW
    information_schema: pd.DataFrame | None = None

    @property
    def pass_count(self) -> int:
        return sum(1 for r in self.results if r.status == "PASS")

    @property
    def fail_count(self) -> int:
        return sum(1 for r in self.results if r.status in ("FAIL", "ERROR"))

    @property
    def all_passed(self) -> bool:
        return self.fail_count == 0


# =====================================================================
# CONNECTION
# =====================================================================

def build_engine(conn_cfg: dict) -> Engine:
    """
    Build a SQLAlchemy engine from config + environment variables.
    Never put credentials directly in the config file or source code.
    """
    server = os.environ.get("ETL_SQL_SERVER", conn_cfg.get("server", ""))
    database = os.environ.get("ETL_SQL_DATABASE", conn_cfg.get("database", ""))
    auth_mode = conn_cfg.get("auth", "ActiveDirectoryInteractive")

    if not server or not database:
        raise ValueError(
            "Server/database not set. Provide via ETL_SQL_SERVER / "
            "ETL_SQL_DATABASE env vars or the config file."
        )

    if auth_mode == "ServicePrincipal":
        # Recommended for unattended / scheduled runs.
        client_id = os.environ["ETL_SQL_CLIENT_ID"]
        client_secret = os.environ["ETL_SQL_CLIENT_SECRET"]
        tenant_id = os.environ["ETL_SQL_TENANT_ID"]
        odbc_str = (
            "Driver={ODBC Driver 18 for SQL Server};"
            f"Server=tcp:{server},1433;Database={database};"
            "Authentication=ActiveDirectoryServicePrincipal;"
            f"UID={client_id};PWD={client_secret};"
            f"Authority Id={tenant_id};"
            "Encrypt=yes;TrustServerCertificate=no;"
        )
    else:
        # Interactive AD auth - fine for manual/local runs only.
        user = os.environ.get("ETL_SQL_USER", conn_cfg.get("user", ""))
        odbc_str = (
            "Driver={ODBC Driver 18 for SQL Server};"
            f"Server=tcp:{server},1433;Database={database};"
            "Authentication=ActiveDirectoryInteractive;"
            f"UID={user};Encrypt=yes;TrustServerCertificate=yes;"
        )

    conn_str = quote_plus(odbc_str)
    return create_engine(f"mssql+pyodbc:///?odbc_connect={conn_str}")


# =====================================================================
# CHECKPOINT MANAGEMENT
# =====================================================================

class CheckpointStore:
    """
    Handles persisting/loading the previous run's counts for partial-sync
    comparisons. Backed by local JSON here for simplicity/portability, but
    the interface is deliberately narrow so it can be swapped for a blob
    container or a control table without touching the engine code.
    """

    def __init__(self, checkpoint_dir: Path):
        self.checkpoint_dir = checkpoint_dir
        self.checkpoint_dir.mkdir(parents=True, exist_ok=True)

    def _path(self, table_name: str) -> Path:
        return self.checkpoint_dir / f"{table_name}_checkpoint.json"

    def load(self, table_name: str) -> dict:
        path = self._path(table_name)
        if not path.exists():
            return {}
        with open(path, "r") as f:
            return json.load(f)

    def save(self, table_name: str, data: dict) -> None:
        path = self._path(table_name)
        with open(path, "w") as f:
            json.dump(data, f, indent=4, default=str)


# =====================================================================
# PIPELINE STATUS CHECKING (Azure Data Factory)
# =====================================================================

@dataclass
class PipelineRunInfo:
    run_id: str
    pipeline_name: str
    status: str            # "Succeeded" | "Failed" | "InProgress" | "Queued" | "Cancelled"
    start_time: datetime | None
    end_time: datetime | None
    message: str = ""


class PipelineStatusChecker:
    """
    Queries Azure Data Factory for the most recent run of a given pipeline,
    within a lookback window. This lets the validator confirm the *load
    itself* actually completed successfully before it bothers checking the
    data - there's no point validating row counts if the pipeline that was
    supposed to populate the table failed or is still running.

    Auth: uses DefaultAzureCredential, which will pick up (in order) a
    service principal from env vars (AZURE_CLIENT_ID / AZURE_CLIENT_SECRET /
    AZURE_TENANT_ID), a managed identity (if running in Azure), or an
    interactively-logged-in Azure CLI session (`az login`) for local runs.
    The identity needs at least "Data Factory Contributor" or a custom role
    with Microsoft.DataFactory/factories/pipelineruns/read.
    """

    def __init__(self, cfg: dict):
        self.cfg = cfg or {}
        self.enabled = bool(self.cfg.get("enabled", False))
        self.client: DataFactoryManagementClient | None = None

        if not self.enabled:
            return

        if not _ADF_SDK_AVAILABLE:
            log.warning(
                "pipeline_monitoring is enabled in config but azure-identity / "
                "azure-mgmt-datafactory are not installed. Run: "
                "pip install azure-identity azure-mgmt-datafactory. "
                "Pipeline status checks will be skipped."
            )
            self.enabled = False
            return

        credential = DefaultAzureCredential()
        self.client = DataFactoryManagementClient(credential, self.cfg["subscription_id"])

    def get_latest_run(self, pipeline_name: str) -> PipelineRunInfo | None:
        """Returns the most recent run of `pipeline_name` within the lookback window, or None."""
        if not self.enabled or self.client is None:
            return None

        lookback_hours = self.cfg.get("lookback_hours", 24)
        now = datetime.utcnow()
        window_start = now - timedelta(hours=lookback_hours)

        filter_params = RunFilterParameters(
            last_updated_after=window_start,
            last_updated_before=now,
        )

        runs = self.client.pipeline_runs.query_by_factory(
            resource_group_name=self.cfg["resource_group"],
            factory_name=self.cfg["factory_name"],
            filter_parameters=filter_params,
        )

        matching = [r for r in runs.value if r.pipeline_name == pipeline_name]
        if not matching:
            return None

        matching.sort(key=lambda r: r.run_start, reverse=True)
        latest = matching[0]

        return PipelineRunInfo(
            run_id=latest.run_id,
            pipeline_name=latest.pipeline_name,
            status=latest.status,
            start_time=latest.run_start,
            end_time=latest.run_end,
            message=latest.message or "",
        )


# =====================================================================
# VALIDATION ENGINE
# =====================================================================

class TableValidator:
    """
    Runs the full generic + custom check suite for a single table config
    and produces a TableRunReport.
    """

    def __init__(self, engine: Engine, table_cfg: dict, global_cfg: dict,
                 checkpoint_store: CheckpointStore,
                 pipeline_checker: "PipelineStatusChecker | None" = None):
        self.engine = engine
        self.cfg = table_cfg
        self.global_cfg = global_cfg
        self.checkpoints = checkpoint_store
        self.pipeline_checker = pipeline_checker
        self.report = TableRunReport(
            table_name=table_cfg["name"],
            schema_name=table_cfg["schema"],
        )

    # -- generic runner --------------------------------------------------

    def _scalar(self, query: str) -> Any:
        return pd.read_sql_query(query, self.engine).iloc[0, 0]

    def _run(self, name: str, fn: Callable[[], CheckResult]) -> None:
        try:
            result = fn()
        except Exception as exc:  # noqa: BLE001 - we want to record any failure
            result = CheckResult(name, "ERROR", "", str(exc))
            log.error("Check '%s' raised an error: %s", name, exc)
        self.report.results.append(result)
        level = logging.INFO if result.status == "PASS" else logging.WARNING
        log.log(level, "[%s] %s -> %s (%s)", result.status, name, result.value, result.remarks)

    # -- individual checks -----------------------------------------------

    def check_pipeline_status(self) -> None:
        """
        Confirms the upstream ADF pipeline that loads this table actually
        ran and succeeded, within the configured lookback window. Skipped
        silently if pipeline_monitoring isn't enabled, or if no
        pipeline_name is set for this table.
        """
        pipeline_name = self.cfg.get("pipeline_name")
        if not self.pipeline_checker or not self.pipeline_checker.enabled or not pipeline_name:
            return

        def _fn() -> CheckResult:
            run = self.pipeline_checker.get_latest_run(pipeline_name)

            if run is None:
                lookback = self.pipeline_checker.cfg.get("lookback_hours", 24)
                return CheckResult(
                    "Pipeline Run Status", "FAIL", "No run found",
                    f"No run of '{pipeline_name}' found in the last {lookback}h - "
                    "either it hasn't run, or the name/scope is wrong.",
                )

            duration = "n/a"
            if run.start_time and run.end_time:
                duration = str(run.end_time - run.start_time)

            remarks = f"RunId={run.run_id}, Duration={duration}"
            if run.message:
                remarks += f", Message={run.message}"

            if run.status == "Succeeded":
                status = "PASS"
            elif run.status in ("InProgress", "Queued"):
                # Not a hard failure - the load may just still be running -
                # but it should not be treated as a clean pass either.
                status = "FAIL"
                remarks = f"Pipeline still '{run.status}' - {remarks}"
            else:
                status = "FAIL"

            return CheckResult("Pipeline Run Status", status, run.status, remarks)

        self._run("Pipeline Run Status", _fn)

    def check_metadata(self) -> None:
        def _fn() -> CheckResult:
            q = f"""
           SELECT
    COLUMN_NAME,
    DATA_TYPE,
    IS_NULLABLE,
    CASE
        WHEN DATA_TYPE IN ('char','varchar','nchar','nvarchar')
            THEN DATA_TYPE + '(' +
                 CASE
                     WHEN CHARACTER_MAXIMUM_LENGTH = -1 THEN 'MAX'
                     ELSE CAST(CHARACTER_MAXIMUM_LENGTH AS VARCHAR(10))
                 END + ')'

        WHEN DATA_TYPE IN ('decimal','numeric')
            THEN DATA_TYPE + '(' +
                 CAST(NUMERIC_PRECISION AS VARCHAR(10)) + ',' +
                 CAST(NUMERIC_SCALE AS VARCHAR(10)) + ')'

        WHEN DATA_TYPE IN ('datetime2','datetimeoffset','time')
            THEN DATA_TYPE + '(' +
                 CAST(DATETIME_PRECISION AS VARCHAR(10)) + ')'

        ELSE DATA_TYPE
    END AS DataTypeLength
FROM INFORMATION_SCHEMA.COLUMNS
where TABLE_SCHEMA = '{self.cfg["schema"]}' and
TABLE_NAME = '{self.cfg["name"]}'
ORDER BY ORDINAL_POSITION;
            """
            df = pd.read_sql_query(q, self.engine)

            # Save dataframe for HTML report
            self.report.information_schema = df

            return CheckResult(
                "Metadata Validation",
                "PASS" if not df.empty else "FAIL",
                len(df),
                "Columns discovered"
            )

        self._run("Metadata Validation", _fn)

    def check_record_count(self) -> None:
        def _fn() -> CheckResult:
            filt = self._org_filter_clause()
            q = f"SELECT COUNT(*) FROM {self.cfg['schema']}.{self.cfg['name']} {filt}"
            count = self._scalar(q)
            return CheckResult("Record Count", "PASS", count, "Total records in scope")
        self._run("Record Count", _fn)

    def check_duplicate_keys(self) -> None:
        def _fn() -> CheckResult:
            keys = ", ".join(self.cfg["primary_keys"])
            soft_delete_col = self.cfg.get("soft_delete_column")
            where = f"WHERE {soft_delete_col} = 0" if soft_delete_col else ""
            q = f"""
            SELECT {keys}, COUNT(*) AS cnt
            FROM {self.cfg['schema']}.{self.cfg['name']}
            {where}
            GROUP BY {keys}
            HAVING COUNT(*) > 1
            """
            df = pd.read_sql_query(q, self.engine)
            return CheckResult("Duplicate Key Validation", "PASS" if df.empty else "FAIL",
                                len(df), f"Duplicates on ({keys})")
        self._run("Duplicate Key Validation", _fn)

    def check_nulls(self) -> None:
        for column in self.cfg.get("mandatory_columns", []):
            def _fn(column=column) -> CheckResult:
                q = f"SELECT COUNT(*) FROM {self.cfg['schema']}.{self.cfg['name']} WHERE {column} IS NULL"
                count = self._scalar(q)
                return CheckResult(f"Null Check - {column}", "PASS" if count == 0 else "FAIL",
                                    count, f"NULLs in {column}")
            self._run(f"Null Check - {column}", _fn)

    def check_latest_record(self) -> None:
        def _fn() -> CheckResult:
            date_col = self.cfg["date_columns"]["last_updated"]
            q = f"SELECT MAX({date_col}) FROM {self.cfg['schema']}.{self.cfg['name']}"
            latest = self._scalar(q)
            return CheckResult("Latest Record Validation", "PASS", latest, f"MAX({date_col})")
        self._run("Latest Record Validation", _fn)

    def check_freshness(self) -> None:
        def _fn() -> CheckResult:
            date_col = self.cfg["date_columns"]["last_updated"]
            threshold = self.cfg.get(
                "freshness_threshold_days",
                self.global_cfg.get("freshness_threshold_days", 1),
            )
            q = f"""
            SELECT DATEDIFF(DAY, MAX({date_col}), GETDATE())
            FROM {self.cfg['schema']}.{self.cfg['name']}
            """
            age_days = self._scalar(q)
            status = "PASS" if age_days is not None and age_days <= threshold else "FAIL"
            return CheckResult("Data Freshness", status, age_days,
                                f"Threshold={threshold} day(s)")
        self._run("Data Freshness", _fn)

    def check_date_integrity(self) -> None:
        def _fn() -> CheckResult:
            ingest_col = self.cfg["date_columns"].get("ingestion")
            last_col = self.cfg["date_columns"]["last_updated"]
            if not ingest_col:
                return CheckResult("Date Integrity Validation", "PASS", "n/a", "No ingestion column configured")
            q = f"""
            SELECT COUNT(*) FROM {self.cfg['schema']}.{self.cfg['name']}
            WHERE {ingest_col} > {last_col}
            """
            count = self._scalar(q)
            return CheckResult("Date Integrity Validation", "PASS" if count == 0 else "FAIL",
                                count, f"{ingest_col} should not exceed {last_col}")
        self._run("Date Integrity Validation", _fn)

    def check_future_dates(self) -> None:
        def _fn() -> CheckResult:
            date_col = self.cfg["date_columns"]["last_updated"]
            q = f"""
            SELECT COUNT(*) FROM {self.cfg['schema']}.{self.cfg['name']}
            WHERE {date_col} > GETDATE()
            """
            count = self._scalar(q)
            return CheckResult("Future Date Validation", "PASS" if count == 0 else "FAIL",
                                count, f"Future values in {date_col}")
        self._run("Future Date Validation", _fn)

    def check_boolean_columns(self) -> None:
        for column in self.cfg.get("boolean_columns", []):
            def _fn(column=column) -> CheckResult:
                q = f"SELECT DISTINCT {column} FROM {self.cfg['schema']}.{self.cfg['name']}"
                df = pd.read_sql_query(q, self.engine)
                invalid = df[~df[column].isin([0, 1, True, False, None])]
                return CheckResult(f"Boolean Validation - {column}",
                                    "PASS" if invalid.empty else "FAIL",
                                    len(invalid), "Only 0/1 values expected")
            self._run(f"Boolean Validation - {column}", _fn)

    def check_not_null_columns(self) -> None:
        for column in self.cfg.get("not_null_columns", []):
            def _fn(column=column) -> CheckResult:
                q = f"SELECT COUNT(*) FROM {self.cfg['schema']}.{self.cfg['name']} WHERE {column} IS NULL"
                count = self._scalar(q)
                return CheckResult(f"Not-Null Validation - {column}",
                                    "PASS" if count == 0 else "FAIL",
                                    count, f"{column} should not be NULL")
            self._run(f"Not-Null Validation - {column}", _fn)

    def check_minimum_volume(self) -> None:
        """
        Guards against the 'silent success' failure mode: a pipeline that
        runs and reports success but loads zero (or suspiciously few) rows.
        Source-vs-target count matching alone won't catch this, because
        0 == 0 still 'passes'. Configure via `min_expected_rows` on the
        table (defaults to 1 - i.e. the table just shouldn't be empty).
        """
        min_rows = self.cfg.get("min_expected_rows", 1)

        def _fn() -> CheckResult:
            filt = self._org_filter_clause()
            q = f"SELECT COUNT(*) FROM {self.cfg['schema']}.{self.cfg['name']} {filt}"
            count = self._scalar(q)
            status = "PASS" if count >= min_rows else "FAIL"
            return CheckResult("Minimum Volume Validation", status, count,
                                f"Expected at least {min_rows} row(s) in scope")
        self._run("Minimum Volume Validation", _fn)

    def check_referential_integrity(self) -> None:
        """
        Confirms foreign keys on this table actually resolve to a row in
        their parent (dimension) table - catches orphaned records that
        null/count checks alone won't surface. Configure via
        `referential_integrity_checks` on the table:

            "referential_integrity_checks": [
              {
                "name": "OrganisationId -> DimOrganisation",
                "child_column": "OrganisationId",
                "parent_schema": "PPG",
                "parent_table": "DimOrganisation",
                "parent_column": "OrganisationId"
              }
            ]
        """
        for rule in self.cfg.get("referential_integrity_checks", []):
            def _fn(rule=rule) -> CheckResult:
                q = f"""
                SELECT COUNT(*) FROM {self.cfg['schema']}.{self.cfg['name']} c
                WHERE c.{rule['child_column']} IS NOT NULL
                  AND NOT EXISTS (
                    SELECT 1 FROM {rule['parent_schema']}.{rule['parent_table']} p
                    WHERE p.{rule['parent_column']} = c.{rule['child_column']}
                  )
                """
                orphan_count = self._scalar(q)
                status = "PASS" if orphan_count == 0 else "FAIL"
                return CheckResult(
                    f"Referential Integrity - {rule['name']}", status, orphan_count,
                    f"Orphaned {rule['child_column']} values not found in "
                    f"{rule['parent_schema']}.{rule['parent_table']}.{rule['parent_column']}",
                )
            self._run(f"Referential Integrity - {rule['name']}", _fn)

    def check_whitespace(self) -> None:
        """
        Flags leading/trailing whitespace in text columns - a common silent
        data-quality issue that slips through null checks (the value isn't
        NULL, it's just ' John ' instead of 'John'), which then breaks
        exact-match joins and reporting downstream. Configure via
        `trimmed_columns` on the table.
        """
        for column in self.cfg.get("trimmed_columns", []):
            def _fn(column=column) -> CheckResult:
                q = f"""
                SELECT COUNT(*) FROM {self.cfg['schema']}.{self.cfg['name']}
                WHERE {column} IS NOT NULL AND LTRIM(RTRIM({column})) <> {column}
                """
                count = self._scalar(q)
                return CheckResult(f"Whitespace Validation - {column}",
                                    "PASS" if count == 0 else "FAIL",
                                    count, f"Untrimmed values in {column}")
            self._run(f"Whitespace Validation - {column}", _fn)

    def check_source_vs_target_count(self) -> tuple[int, int] | None:
        src_cfg = self.cfg.get("source")
        if not src_cfg:
            return None
        result_holder: dict[str, int] = {}

        def _fn() -> CheckResult:
            filt = self._org_filter_clause(source=True)
            src_q = f"SELECT COUNT(*) FROM {src_cfg['schema']}.{src_cfg['table']} {filt}"
            tgt_filt = self._org_filter_clause(source=False)
            tgt_q = f"SELECT COUNT(*) FROM {self.cfg['schema']}.{self.cfg['name']} {tgt_filt}"
            source_count = self._scalar(src_q)
            target_count = self._scalar(tgt_q)
            result_holder["source"] = int(source_count)
            result_holder["target"] = int(target_count)
            status = "PASS" if source_count == target_count else "FAIL"
            return CheckResult("Source vs Target Count Validation (scoped)", status,
                                f"Source={source_count}, Target={target_count}",
                                "Scoped record count comparison")
        self._run("Source vs Target Count Validation (scoped)", _fn)
        return (result_holder.get("source"), result_holder.get("target")) if result_holder else None

    def check_full_sync(self) -> tuple[int, int] | None:
        src_cfg = self.cfg.get("source")
        if not src_cfg:
            return None
        result_holder: dict[str, int] = {}

        def _fn() -> CheckResult:
            source_count = self._scalar(f"SELECT COUNT(*) FROM {src_cfg['schema']}.{src_cfg['table']}")
            target_count = self._scalar(f"SELECT COUNT(*) FROM {self.cfg['schema']}.{self.cfg['name']}")
            result_holder["source"] = int(source_count)
            result_holder["target"] = int(target_count)
            status = "PASS" if source_count == target_count else "FAIL"
            return CheckResult("Full Sync Validation (whole table)", status,
                                f"Source={source_count}, Target={target_count}",
                                "Unscoped total record counts")
        self._run("Full Sync Validation (whole table)", _fn)
        return (result_holder.get("source"), result_holder.get("target")) if result_holder else None

    def check_partial_sync(self, current_source: int | None, current_target: int | None) -> None:
        if current_source is None or current_target is None:
            return

        def _fn() -> CheckResult:
            prev = self.checkpoints.load(self.cfg["name"])
            prev_source = prev.get("source_count")
            prev_target = prev.get("target_count")
            if prev_source is None or prev_target is None:
                return CheckResult("Partial Sync Validation", "PASS",
                                    f"Source={current_source}, Target={current_target}",
                                    "First execution - no checkpoint yet")
            src_inc = current_source - prev_source
            tgt_inc = current_target - prev_target
            status = "PASS" if src_inc == tgt_inc else "FAIL"
            return CheckResult(
                "Partial Sync Validation", status,
                f"SourceInc={src_inc}, TargetInc={tgt_inc}",
                f"Previous Source={prev_source}, Previous Target={prev_target}",
            )
        self._run("Partial Sync Validation", _fn)

    def check_custom(self) -> None:
        """
        Runs arbitrary, table-specific SQL checks defined in config, e.g. a
        join/consistency check that doesn't fit a generic pattern. Each
        entry declares whether an empty result set (or a zero scalar) is
        the passing condition.
        """
        for custom in self.cfg.get("custom_checks", []):
            name = custom["name"]

            def _fn(custom=custom) -> CheckResult:
                df = pd.read_sql_query(custom["query"], self.engine)
                if custom.get("expect") == "zero":
                    value = df.iloc[0, 0]
                    status = "PASS" if value == 0 else "FAIL"
                else:  # default: expect empty result set
                    value = len(df)
                    status = "PASS" if df.empty else "FAIL"
                return CheckResult(custom["name"], status, value,
                                    custom.get("remarks", "Custom check"))
            self._run(name, _fn)

    def _org_filter_clause(self, source: bool = False) -> str:
        org_cfg = self.cfg.get("org_filter")
        if not org_cfg:
            return ""
        col = org_cfg["source_column"] if source else org_cfg["target_column"]
        return f"WHERE {col} = '{org_cfg['value']}'"

    # -- orchestration -----------------------------------------------------

    def run_all(self) -> TableRunReport:
        log.info("=== Validating %s.%s ===", self.cfg["schema"], self.cfg["name"])
        self.check_pipeline_status()
        self.check_metadata()
        self.check_record_count()
        self.check_minimum_volume()
        self.check_duplicate_keys()
        self.check_nulls()
        self.check_referential_integrity()
        self.check_whitespace()
        self.check_latest_record()
        self.check_freshness()
        self.check_date_integrity()
        self.check_future_dates()
        self.check_boolean_columns()
        self.check_not_null_columns()
        self.check_source_vs_target_count()
        full_sync = self.check_full_sync()
        self.check_custom()

        if full_sync:
            source_count, target_count = full_sync
            self.check_partial_sync(source_count, target_count)
            self.checkpoints.save(self.cfg["name"], {
                "source_count": source_count,
                "target_count": target_count,
                "run_at": datetime.now().isoformat(),
            })

        self.report.finished_at = datetime.now()
        return self.report


# =====================================================================
# REPORTING
# =====================================================================

REPORT_TEMPLATE = """<!DOCTYPE html>
<html>
<head>
<meta charset="utf-8">
<title>ETL Validation Report</title>
<style>
  :root {{
    --pass: #1e7e34; --fail: #b02a37; --bg: #f5f6f8; --card: #ffffff;
    --border: #e2e4e8; --text: #222; --muted: #6b7280; --accent: #1f4e78;
  }}
  * {{ box-sizing: border-box; }}
  body {{ font-family: -apple-system, Segoe UI, Roboto, Arial, sans-serif;
          margin: 0; background: var(--bg); color: var(--text); }}
  header {{ background: linear-gradient(135deg, #1f4e78, #14365a); color: white; padding: 32px 40px; }}
  header h1 {{ margin: 0 0 6px 0; font-size: 24px; }}
  header p {{ margin: 0; opacity: 0.85; font-size: 13px; }}
  .container {{ padding: 28px 40px 48px; max-width: 1100px; margin: 0 auto; }}

  .exec-summary {{ background: var(--card); border: 1px solid var(--border); border-radius: 12px;
                    padding: 24px 28px; margin-bottom: 28px; box-shadow: 0 1px 3px rgba(0,0,0,.05); }}
  .exec-summary h2 {{ margin: 0 0 10px 0; font-size: 15px; color: var(--accent);
                       text-transform: uppercase; letter-spacing: .05em; }}
  .exec-summary p {{ margin: 0 0 14px 0; font-size: 14px; line-height: 1.6; color: #333; }}
  .exec-summary p:last-child {{ margin-bottom: 0; }}

  .overall-badge {{ display: inline-block; padding: 6px 16px; border-radius: 999px;
                     font-size: 13px; font-weight: 700; margin-bottom: 4px; }}
  .overall-badge.pass {{ background: #d4edda; color: var(--pass); }}
  .overall-badge.fail {{ background: #f8d7da; color: var(--fail); }}

  .summary {{ display: flex; gap: 16px; margin-bottom: 12px; flex-wrap: wrap; }}
  .card {{ background: var(--card); border: 1px solid var(--border); border-radius: 10px;
           padding: 16px 20px; min-width: 150px; flex: 1; }}
  .card .num {{ font-size: 30px; font-weight: 700; }}
  .card .label {{ font-size: 12px; color: var(--muted); text-transform: uppercase; letter-spacing: .04em; }}
  .card.pass .num {{ color: var(--pass); }}
  .card.fail .num {{ color: var(--fail); }}
  .card.rate .num {{ color: var(--accent); }}

  .progress-track {{ background: #e9ecef; border-radius: 999px; height: 10px; overflow: hidden; margin-top: 6px; }}
  .progress-fill {{ background: var(--pass); height: 100%; }}

  table {{ border-collapse: collapse; width: 100%; background: var(--card);
           border-radius: 10px; overflow: hidden; box-shadow: 0 1px 3px rgba(0,0,0,.06); }}
  th {{ background: var(--accent); color: white; padding: 10px 12px; text-align: left; font-size: 13px; }}
  td {{ border-top: 1px solid var(--border); padding: 10px 12px; font-size: 13px; vertical-align: top; }}
  tr.pass td.status {{ color: var(--pass); font-weight: 700; }}
  tr.fail td.status {{ color: var(--fail); font-weight: 700; }}
  .table-section {{ margin-bottom: 32px; }}
  .table-section h2 {{ font-size: 16px; margin: 0 0 10px 0; display: flex; align-items: center; gap: 10px; }}
  .table-section .meta {{ font-size: 12px; color: var(--muted); font-weight: 400; margin-left: auto; }}
  .badge {{ display: inline-block; padding: 2px 10px; border-radius: 999px; font-size: 12px; font-weight: 700; }}
  .badge.pass {{ background: #d4edda; color: var(--pass); }}
  .badge.fail {{ background: #f8d7da; color: var(--fail); }}

  footer {{ text-align: center; font-size: 12px; color: var(--muted); padding: 24px 0 8px; }}
</style>
</head>
<body>
<header>
  <h1>ETL Validation Report</h1>
  <p>Generated: {generated_at} &nbsp;|&nbsp; Tables validated: {table_count}</p>
</header>
<div class="container">

  <div class="exec-summary">
    <h2>Executive Summary</h2>
    <span class="overall-badge {overall_run_class}">{overall_run_label}</span>
    <p>
      This run executed <strong>{total_checks} automated validation checks</strong> across
      <strong>{table_count} table(s)</strong>, covering schema/metadata integrity, record
      volume, duplicate and null-key detection, referential integrity, data freshness and
      date-logic sanity, whitespace/format hygiene, and source-to-target reconciliation
      (both full and incremental sync). {pipeline_summary_sentence}
    </p>
    <div class="summary">
      <div class="card pass"><div class="num">{total_pass}</div><div class="label">Checks Passed</div></div>
      <div class="card fail"><div class="num">{total_fail}</div><div class="label">Checks Failed</div></div>
      <div class="card rate">
        <div class="num">{pass_rate}%</div>
        <div class="label">Overall Pass Rate</div>
        <div class="progress-track"><div class="progress-fill" style="width:{pass_rate}%"></div></div>
      </div>
    </div>
  </div>

  {table_sections}
</div>
<footer>Generated automatically by the ETL Validation Framework - no manual steps required.</footer>
</body>
</html>
"""

TABLE_SECTION_TEMPLATE = """
<div class="table-section">
  <h2>{schema}.{table}
    <span class="badge {overall_class}">{overall_label}</span>
    <span class="meta">{check_count} checks &middot; completed in {duration}</span>
  </h2>
  <table>
    <tr><th>Validation</th><th>Status</th><th>Value</th><th>Remarks</th></tr>
    {rows}
  </table>
</div>
"""
INFO_SCHEMA_TEMPLATE = """
<div class="table-section">

<h2>INFORMATION_SCHEMA</h2>

<table>

<tr>
    <th>Column Name</th>
    <th>Data Type</th>
    <th>Nullable</th>
    <th>Data Type / Length</th>
</tr>

{rows}

</table>

</div>
"""

ROW_TEMPLATE = """<tr class="{css_class}">
  <td>{validation}</td><td class="status">{status}</td><td>{value}</td><td>{remarks}</td>
</tr>"""


def render_report(reports: list[TableRunReport]) -> str:

    total_pass = sum(r.pass_count for r in reports)
    total_fail = sum(r.fail_count for r in reports)
    total_checks = total_pass + total_fail

    pass_rate = round((total_pass / total_checks) * 100, 1) if total_checks else 0

    overall_run_pass = total_fail == 0

    pipeline_checks_present = any(
        any(x.validation == "Pipeline Run Status" for x in report.results)
        for report in reports
    )

    pipeline_summary_sentence = (
        "Upstream pipeline run status was also verified for the applicable table(s) before data checks were run."
        if pipeline_checks_present else ""
    )

    sections = []

    for report in reports:

        rows = "".join(
            ROW_TEMPLATE.format(
                css_class="pass" if r.status == "PASS" else "fail",
                validation=r.validation,
                status=r.status,
                value=r.value,
                remarks=r.remarks,
            )
            for r in report.results
        )

        overall_class = "pass" if report.fail_count == 0 else "fail"
        overall_label = "PASS" if report.fail_count == 0 else f"{report.fail_count} FAILED"

        duration = "N/A"

        if report.finished_at:
            duration = str(report.finished_at - report.started_at).split(".")[0]

        table_html = TABLE_SECTION_TEMPLATE.format(
            schema=report.schema_name,
            table=report.table_name,
            rows=rows,
            overall_class=overall_class,
            overall_label=overall_label,
            check_count=len(report.results),
            duration=duration,
        )

        # ---------------------------------------------------------
        # INFORMATION_SCHEMA
        # ---------------------------------------------------------

        info_html = ""

        if report.information_schema is not None and not report.information_schema.empty:

            info_rows = ""

            for _, row in report.information_schema.iterrows():
                info_rows += f"""
                <tr>
                    <td>{row.get('COLUMN_NAME', '')}</td>
                    <td>{row.get('DATA_TYPE', '')}</td>
                    <td>{row.get('IS_NULLABLE', '')}</td>
                    <td>{row.get('DataTypeLength', '')}</td>
                </tr>
                """

            info_html = INFO_SCHEMA_TEMPLATE.format(rows=info_rows)

        sections.append(table_html + info_html)

    return REPORT_TEMPLATE.format(
        generated_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        table_count=len(reports),
        total_pass=total_pass,
        total_fail=total_fail,
        total_checks=total_checks,
        pass_rate=pass_rate,
        overall_run_class="pass" if overall_run_pass else "fail",
        overall_run_label="ALL VALIDATIONS PASSED" if overall_run_pass else f"{total_fail} CHECK(S) FAILED",
        pipeline_summary_sentence=pipeline_summary_sentence,
        table_sections="\n".join(sections),
    )


# =====================================================================
# MAIN
# =====================================================================

def load_config(path: str) -> dict:
    with open(path, "r") as f:
        return json.load(f)


def main() -> int:
    parser = argparse.ArgumentParser(description="Generic ETL validation runner")
    parser.add_argument(
        "--config",
        default="config.json",
        help="Path to config JSON (default: config.json in the current directory)",
    )
    parser.add_argument("--table", help="Run only this table (by name) instead of all configured tables")
    args = parser.parse_args()

    if not Path(args.config).exists():
        log.error(
            "Config file not found: %s\n"
            "Pass the path explicitly, e.g.: python %s --config /full/path/to/config.json",
            args.config, Path(__file__).name,
        )
        return 2

    cfg = load_config(args.config)
    engine = build_engine(cfg["connection"])

    checkpoint_dir = Path(cfg.get("checkpoint_dir", "checkpoints"))
    report_dir = Path(cfg.get("report_dir", "reports"))
    report_dir.mkdir(parents=True, exist_ok=True)
    checkpoints = CheckpointStore(checkpoint_dir)
    pipeline_checker = PipelineStatusChecker(cfg.get("pipeline_monitoring", {}))

    tables = cfg["tables"]
    if args.table:
        tables = [t for t in tables if t["name"] == args.table]
        if not tables:
            log.error("Table '%s' not found in config", args.table)
            return 2

    reports: list[TableRunReport] = []
    for table_cfg in tables:
        validator = TableValidator(engine, table_cfg, cfg, checkpoints, pipeline_checker)
        reports.append(validator.run_all())

    html = render_report(reports)
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    report_path = report_dir / f"ETL_Validation_Report_{timestamp}.html"

    # Save report
    report_path.write_text(html, encoding="utf-8")

    # Absolute path
    report_path = report_path.resolve()

    total_fail = sum(r.fail_count for r in reports)

    log.info("Report written to %s", report_path)
    log.info(
        "Result: %d passed, %d failed across %d table(s)",
        sum(r.pass_count for r in reports),
        total_fail,
        len(reports),
    )

    # Print report location
    print("\n" + "=" * 80)
    print("ETL Validation completed successfully.")
    print(f"HTML Report : {report_path}")
    print("=" * 80)

    # Open report in default browser
    try:
        webbrowser.open(report_path.as_uri())
        print("Opening HTML report in your default browser...")
    except Exception as ex:
        log.warning("Unable to launch browser: %s", ex)

    # Non-zero exit code lets a pipeline (ADF/Airflow/cron) gate on this run.
    return 1 if total_fail > 0 else 0


if __name__ == "__main__":
    sys.exit(main())