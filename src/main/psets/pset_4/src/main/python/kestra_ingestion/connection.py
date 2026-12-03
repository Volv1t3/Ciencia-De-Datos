"""Snowflake connection settings shared by provisioning and audit uploads."""
import os
import re


def operations_namespace() -> str:
    database = os.getenv("SNOWFLAKE_OPERATIONS_DATABASE", "S_CDATOS_PSET4")
    schema = os.getenv("SNOWFLAKE_OPERATIONS_SCHEMA", "S_CDATOS_OPERACIONES")
    if not all(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v) for v in (database, schema)):
        raise ValueError("Invalid operations identifier")
    return f"{database}.{schema}"


def connect(*, select_namespace=True):
    import snowflake.connector

    def required(name):
        value = os.getenv(name, "").strip()
        if not value:
            raise ValueError(f"Missing {name}")
        return value

    database, schema = operations_namespace().split('.')
    credential = os.getenv("SNOWFLAKE_EDA_PAT", "").strip() or required("SNOWFLAKE_PASSWORD")
    config = dict(account=required("SNOWFLAKE_ACCOUNT"), user=required("SNOWFLAKE_USER"),
                  password=credential, warehouse=required("SNOWFLAKE_WAREHOUSE"),
                  database=database, schema=schema, login_timeout=10, network_timeout=30,
                  session_parameters={"TIMEZONE": "UTC", "STATEMENT_TIMEOUT_IN_SECONDS": int(os.getenv("SNOWFLAKE_STATEMENT_TIMEOUT_SECONDS", "120"))})
    if not select_namespace:
        config.pop("database")
        config.pop("schema")
    if os.getenv("SNOWFLAKE_ROLE"):
        config["role"] = os.environ["SNOWFLAKE_ROLE"]
    return snowflake.connector.connect(**config)
