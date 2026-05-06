"""Unit tests for DQLensOperator."""

from unittest.mock import MagicMock, patch

import pytest


class TestDQLensOperator:
    def test_import(self):
        from dqlens_airflow.operators import DQLensOperator
        assert DQLensOperator is not None

    def test_init_params(self):
        from dqlens_airflow.operators import DQLensOperator

        op = DQLensOperator(
            task_id="test",
            conn_id="my_postgres",
            schema="analytics",
            focus="high",
            quick=True,
            tables=["orders", "customers"],
            exclude_tables=["tmp_*"],
            fail_on_findings=False,
        )

        assert op.conn_id == "my_postgres"
        assert op.schema == "analytics"
        assert op.focus == "high"
        assert op.quick is True
        assert op.tables == ["orders", "customers"]
        assert op.exclude_tables == ["tmp_*"]
        assert op.fail_on_findings is False

    def test_get_connection_url_postgres(self):
        from dqlens_airflow.operators import DQLensOperator

        op = DQLensOperator(task_id="test", conn_id="pg")

        mock_conn = MagicMock()
        mock_conn.conn_type = "postgres"
        mock_conn.login = "user"
        mock_conn.password = "pass"
        mock_conn.host = "localhost"
        mock_conn.port = 5432
        mock_conn.schema = "mydb"

        with patch("dqlens_airflow.operators.BaseHook.get_connection", return_value=mock_conn):
            url = op._get_connection_url()

        assert url == "postgresql://user:pass@localhost:5432/mydb"

    def test_get_connection_url_mysql(self):
        from dqlens_airflow.operators import DQLensOperator

        op = DQLensOperator(task_id="test", conn_id="mysql")

        mock_conn = MagicMock()
        mock_conn.conn_type = "mysql"
        mock_conn.login = "root"
        mock_conn.password = "secret"
        mock_conn.host = "db.example.com"
        mock_conn.port = 3306
        mock_conn.schema = "warehouse"

        with patch("dqlens_airflow.operators.BaseHook.get_connection", return_value=mock_conn):
            url = op._get_connection_url()

        assert url == "mysql://root:secret@db.example.com:3306/warehouse"

    def test_get_connection_url_duckdb(self):
        from dqlens_airflow.operators import DQLensOperator

        op = DQLensOperator(task_id="test", conn_id="duck")

        mock_conn = MagicMock()
        mock_conn.conn_type = "duckdb"
        mock_conn.host = "/data/warehouse.duckdb"

        with patch("dqlens_airflow.operators.BaseHook.get_connection", return_value=mock_conn):
            url = op._get_connection_url()

        assert url == "duckdb:////data/warehouse.duckdb"

    def test_get_connection_url_unsupported_raises(self):
        from airflow.exceptions import AirflowException
        from dqlens_airflow.operators import DQLensOperator

        op = DQLensOperator(task_id="test", conn_id="bad")

        mock_conn = MagicMock()
        mock_conn.conn_type = "bigquery"
        mock_conn.get_uri.return_value = None

        with patch("dqlens_airflow.operators.BaseHook.get_connection", return_value=mock_conn):
            with pytest.raises(AirflowException, match="Unsupported"):
                op._get_connection_url()

    def test_provider_info(self):
        from dqlens_airflow import get_provider_info

        info = get_provider_info()
        assert info["package-name"] == "airflow-provider-dqlens"
        assert info["name"] == "DQLens"
        assert "versions" in info
