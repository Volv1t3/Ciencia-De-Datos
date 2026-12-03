"""Kestra task entrypoints: provision first, then ingest (no autonomous polling)."""
import argparse
import logging
import os
from pathlib import Path
from operational.logging import configure_logging, bind_context
from kestra_ingestion.consumer import Consumer
from kestra_ingestion.provision import provision
from kestra_ingestion.snowflake import SnowflakeWriter


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["provision", "ingest"])
    args = parser.parse_args()
    logger = configure_logging("kestra", os.getenv("KESTRA_LOG_DIR", "/var/log/pset4/kestra"))
    context = {key: os.getenv(env, "manual") for key,env in {
        "execution_id":"KESTRA_EXECUTION_ID", "flow_id":"KESTRA_FLOW_ID", "task_id":"KESTRA_TASK_ID"}.items()}
    with bind_context(**context):
        logger.info(args.command + "_started")
        try:
            if args.command == "provision":
                provision(Path(os.getenv("AUDIT_DDL_DIR", "/app/sql")))
            else:
                count = Consumer(os.getenv("TRANSACTIONS_DIR", "/workspace/transactions"), SnowflakeWriter()).drain()
                logger.info("ingest_completed", extra={"rows": count})
        except Exception as error:
            logger.error(args.command + "_failed", extra={"error_type": type(error).__name__})
            raise SystemExit(1) from None

if __name__ == "__main__":
    main()
