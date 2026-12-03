"""Explicit schema provisioning, run once with an authorized DDL role; not on every request."""
import argparse
import logging
from pathlib import Path
from kestra_ingestion.connection import connect, operations_namespace


def provision(directory: Path) -> None:
    namespace = operations_namespace()
    database = namespace.split('.')[0]
    with connect(select_namespace=False) as connection:
        for name in ('001_predicciones.sql', '002_clasificaciones.sql', '003_simulacion.sql', '004_monitoreo.sql'):
            sql = (directory / name).read_text()
            sql = sql.replace('S_CDATOS_PSET4.S_CDATOS_OPERACIONES', namespace)
            sql = sql.replace('CREATE DATABASE IF NOT EXISTS S_CDATOS_PSET4;',
                              f'CREATE DATABASE IF NOT EXISTS {database};')
            # Standalone trailing comments otherwise become an empty connector statement.
            sql = "\n".join(line for line in sql.splitlines() if not line.lstrip().startswith("--"))
            connection.execute_string(sql)
            logging.getLogger('pset4.kestra.provision').info('schema_step_applied: ' + name)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--ddl-dir', type=Path, required=True)
    provision(parser.parse_args().ddl_dir)
