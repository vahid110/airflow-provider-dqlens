"""Apache Airflow provider for DQLens data quality checks."""

__version__ = "0.1.0"


def get_provider_info():
    return {
        "package-name": "airflow-provider-dqlens",
        "name": "DQLens",
        "description": "Auto-generated data quality checks for Airflow DAGs.",
        "versions": [__version__],
    }
