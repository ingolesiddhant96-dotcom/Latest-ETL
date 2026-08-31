# ETL Validation Framework

A generic, config-driven engine for validating ETL loads between a source
(landing) table and a target (warehouse) table in Azure SQL.

## Why this version instead of a single hardcoded script

| Original script | This framework |
|---|---|
| One table hardcoded into the file | Any number of tables via `config.json` |
| Credentials hardcoded in source | Read from environment variables |
| ~15 repeated try/except blocks | One generic check runner |
| `print()` only | Structured logging |
| No exit code | Exits 1 on any failure — can gate a pipeline |
| Report overwrites each run | Timestamped report per run |
| Checkpoint = local file only | Same interface, easy to swap for blob/DB storage |

## Setup

```bash
pip install pandas sqlalchemy pyodbc

# Optional - only needed if you enable pipeline_monitoring (checks ADF pipeline run status)
pip install azure-identity azure-mgmt-datafactory
```

Set connection details as environment variables (don't put them in the config file or in git):

```bash
export ETL_SQL_SERVER="paz-qa-ins-sqlds.database.windows.net"
export ETL_SQL_DATABASE="paz-qa-ins-sqldb"
export ETL_SQL_USER="you@yourorg.com"          # interactive AD auth
# --- or, for scheduled/unattended runs ---
export ETL_SQL_CLIENT_ID="..."
export ETL_SQL_CLIENT_SECRET="..."
export ETL_SQL_TENANT_ID="..."
```

For the service-principal path, set `"auth": "ServicePrincipal"` in the config's `connection` block.

## Run

```bash
# Validate every table in the config
python etl_validation_framework.py --config config.json

# Validate a single table
python etl_validation_framework.py --config config.json --table DimAdmApplicationTraveller
```

Output:
- `reports/ETL_Validation_Report_<timestamp>.html` — styled report with a pass/fail summary and one section per table
- `checkpoints/<table>_checkpoint.json` — counts used for the next run's partial-sync comparison
- Exit code `0` if everything passed, `1` if anything failed, `2` on bad input — wire this into your pipeline's failure condition

## Adding a new table

No code changes needed. Add a new object to `"tables"` in `config.json`:

```json
{
  "name": "YourTable",
  "schema": "YourSchema",
  "primary_keys": ["Id", "OrganisationId"],
  "mandatory_columns": ["Id", "LastUpdatedDate"],
  "date_columns": { "ingestion": "IngestionDate", "last_updated": "LastUpdatedDate" },
  "source": { "schema": "Landing", "table": "YourSourceTable" }
}
```

Optional blocks: `soft_delete_column`, `not_null_columns`, `boolean_columns`,
`org_filter` (scopes record-count/source-vs-target checks to one org),
`freshness_threshold_days` (overrides the global default), and
`custom_checks` for anything table-specific (e.g. a join-consistency query)
that doesn't fit a generic pattern — each takes a `query` and whether the
passing condition is an empty result set (`"expect": "empty"`) or a zero
scalar (`"expect": "zero"`).

## Pipeline status checking (Azure Data Factory)

Before trusting any data validation result, it's worth confirming the pipeline
that's supposed to have loaded the table actually ran and succeeded. Enable
this in `config.json`:

```json
"pipeline_monitoring": {
  "enabled": true,
  "subscription_id": "your-subscription-id",
  "resource_group": "your-resource-group",
  "factory_name": "your-data-factory-name",
  "lookback_hours": 24
}
```

Then set `"pipeline_name"` on any table you want checked:

```json
{
  "name": "DimAdmApplicationTraveller",
  "schema": "PPG",
  "pipeline_name": "PL_Load_DimAdmApplicationTraveller",
  ...
}
```

This adds a **"Pipeline Run Status"** row to that table's section of the
report, showing the run ID, duration, and outcome — before any of the data
checks run.

**Authentication:** uses `DefaultAzureCredential`, which tries, in order:
1. A service principal from env vars: `AZURE_CLIENT_ID`, `AZURE_CLIENT_SECRET`, `AZURE_TENANT_ID` (recommended for scheduled runs)
2. A managed identity, if running inside Azure (VM, Function, Container App, etc.)
3. Your logged-in Azure CLI session (`az login`) — convenient for local testing

The identity needs read access to the factory — the built-in **"Data Factory
Contributor"** role, or a custom role with
`Microsoft.DataFactory/factories/pipelineruns/read`.

**How results are scored:**

| ADF pipeline run status | Report status |
|---|---|
| `Succeeded` | PASS |
| `Failed` | FAIL |
| `InProgress` / `Queued` | FAIL (treated as "not confirmed good" rather than a false pass) |
| No run found in the lookback window | FAIL — the pipeline name or window is probably wrong, or it genuinely hasn't run |

If `pipeline_monitoring.enabled` is `false`, or a table has no
`pipeline_name` set, this check is skipped entirely for that table — no
errors, no noise in the report.

## Suggested next steps for production hardening

1. Move checkpoints from local JSON to a small SQL control table or blob storage, so runs survive container restarts.
2. Add a webhook/email notifier that fires when `total_fail > 0`.
3. Move secrets to Azure Key Vault and pull them at runtime instead of env vars, if running in ADF/Functions.
4. Add a `--fail-fast` flag if you want the pipeline to stop at the first failed table rather than running all and reporting at the end.
