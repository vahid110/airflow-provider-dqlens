"""DQLens Airflow Operator: run data quality checks as a DAG task."""

from __future__ import annotations

from typing import Any

from airflow.exceptions import AirflowException
from airflow.hooks.base import BaseHook
from airflow.models import BaseOperator


class DQLensOperator(BaseOperator):
    """Run DQLens data quality checks against a database.

    Profiles the database, compares against baseline, and fails the task
    if data quality problems are found.

    :param conn_id: Airflow connection ID for the database
    :param schema: Schema to profile (default: public)
    :param focus: Severity filter - "high", "medium", or "all"
    :param quick: Use sampling for faster profiling
    :param tables: List of specific tables to profile (None = all)
    :param exclude_tables: Tables to skip (glob patterns)
    :param fail_on_findings: Fail task if problems found (default: True)
    """

    template_fields = ("conn_id", "schema", "focus")

    def __init__(
        self,
        conn_id: str,
        schema: str = "public",
        focus: str = "all",
        quick: bool = False,
        tables: list[str] | None = None,
        exclude_tables: list[str] | None = None,
        fail_on_findings: bool = True,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.conn_id = conn_id
        self.schema = schema
        self.focus = focus
        self.quick = quick
        self.tables = tables
        self.exclude_tables = exclude_tables
        self.fail_on_findings = fail_on_findings

    def execute(self, context: Any) -> dict[str, Any]:
        """Execute DQLens profiling and checks."""
        from dqlens.baseline import load_previous_profile, save_profile
        from dqlens.config import init_dqlens_dir
        from dqlens.connectors.factory import get_connector
        from dqlens.engine import run_checks
        from dqlens.profiler_v2 import profile_database

        # Get connection URL from Airflow connection
        conn_url = self._get_connection_url()

        self.log.info(f"DQLens: profiling schema '{self.schema}' via connection '{self.conn_id}'")

        # Initialize
        init_dqlens_dir(conn_url, self.schema, exclude_tables=self.exclude_tables)

        # Profile
        connector = get_connector(conn_url)
        with connector.connect() as conn:
            profile = profile_database(
                db=connector,
                conn=conn,
                schema=self.schema,
                tables=self.tables,
                exclude_tables=self.exclude_tables,
                quick=self.quick,
            )

            # Save baseline
            save_profile(profile)

            # Load previous for comparison
            previous = load_previous_profile()

            # Run checks
            results = run_checks(profile, baseline=previous, conn=conn)

        # Log results
        table_count = len(profile.tables)
        col_count = sum(len(t.columns) for t in profile.tables)
        self.log.info(
            f"DQLens: profiled {table_count} tables, {col_count} columns. "
            f"Found {results.total_findings} findings, {results.total_passed} passed."
        )

        # Filter by focus
        findings = results.all_findings
        if self.focus == "high":
            findings = [f for f in findings if f.severity.value == "HIGH"]
        elif self.focus == "medium":
            findings = [f for f in findings if f.severity.value in ("HIGH", "MEDIUM")]

        # Log findings
        for finding in findings:
            self.log.warning(f"DQLens: [{finding.severity.value}] {finding.table}.{finding.column}: {finding.message}")

        # Build result dict for XCom
        result = {
            "findings_count": len(findings),
            "total_findings": results.total_findings,
            "passed_count": results.total_passed,
            "tables_profiled": table_count,
            "findings": [
                {
                    "table": f.table,
                    "column": f.column,
                    "severity": f.severity.value,
                    "message": f.message,
                }
                for f in findings
            ],
        }

        # Fail if configured
        if self.fail_on_findings and len(findings) > 0:
            raise AirflowException(
                f"DQLens found {len(findings)} data quality problem(s). "
                f"Set fail_on_findings=False to continue on findings."
            )

        return result

    def _get_connection_url(self) -> str:
        """Build a connection URL from an Airflow connection."""
        conn = BaseHook.get_connection(self.conn_id)

        if conn.conn_type in ("postgres", "postgresql"):
            return (
                f"postgresql://{conn.login}:{conn.password}"
                f"@{conn.host}:{conn.port or 5432}/{conn.schema}"
            )
        elif conn.conn_type == "mysql":
            return (
                f"mysql://{conn.login}:{conn.password}"
                f"@{conn.host}:{conn.port or 3306}/{conn.schema}"
            )
        elif conn.conn_type == "sqlite":
            return f"sqlite:///{conn.host}"
        elif conn.conn_type == "duckdb":
            return f"duckdb:///{conn.host}"
        else:
            # Try using the URI directly
            uri = conn.get_uri()
            if uri:
                return uri
            raise AirflowException(
                f"Unsupported connection type: {conn.conn_type}. "
                f"Supported: postgres, mysql, sqlite, duckdb."
            )
