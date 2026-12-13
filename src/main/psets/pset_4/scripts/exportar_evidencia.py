"""Exporta los CSV de evidencia de la entrega final a docs/ desde las fuentes reales.

No genera datos: cada CSV sale de MLflow, de Snowflake o de los informes de monitoreo que
escribió el worker. Si una fuente no está accesible, el comando falla sin escribir nada.

Uso, desde src/main/psets/pset_4 con PYTHONPATH=src/main/python:

  # corridas.csv y reentrenamientos.csv (misma lógica que `retraining.reentrenar export`)
  MLFLOW_TRACKING_URI=http://172.28.230.10:5050 python scripts/exportar_evidencia.py mlflow

  # predicciones.csv, monitoreo.csv y alertas.csv desde S_CDATOS_PSET4.S_CDATOS_OPERACIONES
  # (credenciales SNOWFLAKE_* del .env, como en kestra_ingestion/connection.py)
  python scripts/exportar_evidencia.py snowflake --simulation-id nov2019_2048ssd_20261202

  # alternativa para alertas.csv: informes monitoring_<escenario>_<lote>.json del store
  python scripts/exportar_evidencia.py alertas-store \
      --store src/res/operational/simulations/nov2019_2048ssd_20261202
"""
import argparse
import json
import os
from pathlib import Path
import re
import sys

PSET = Path(__file__).resolve().parents[1]
DOCS = PSET / 'docs'
EXPERIMENT = 'ssd-failure-mc1'
ALERT_COLUMNS = ['simulation_id', 'escenario', 'lote', 'version_modelo', 'run_id', 'alert_id',
                 'metrica', 'feature', 'valor', 'umbral', 'severidad', 'receptor', 'accion',
                 'estado', 'ventana']


def write(frame, directory, name):
    import pandas as pd

    path = Path(directory) / name
    frame = frame.copy()
    for column in frame.columns:
        # VARIANT/listas/dicts como JSON para que el CSV sea legible y estable.
        if frame[column].map(lambda v: isinstance(v, (dict, list))).any():
            frame[column] = frame[column].map(lambda v: json.dumps(v, ensure_ascii=False, sort_keys=True)
                                              if isinstance(v, (dict, list)) else v)
    if not isinstance(frame, pd.DataFrame) or frame.empty:
        raise ValueError(f'{name}: la fuente no devolvió filas; no se escribe un CSV vacío')
    frame.to_csv(path, index=False)
    print(f'{path}: {len(frame)} filas')


def export_mlflow(directory, experiment):
    """Equivalente a retraining.reentrenar.export_runs, sin importar el stack de reentrenamiento."""
    import mlflow

    runs = mlflow.search_runs(experiment_names=[experiment], max_results=50_000)
    if runs.empty or 'tags.fase' not in runs:
        raise ValueError('No se encontraron corridas del experimento con fase')
    retraining = runs[runs['tags.fase'] == 'reentrenamiento']
    if retraining.empty:
        raise ValueError('No hay corridas reales de reentrenamiento para exportar')
    write(runs, directory, 'corridas.csv')
    write(retraining, directory, 'reentrenamientos.csv')


def alert_rows(report, scope):
    rows = []
    for alert in report.get('alerts') or []:
        rows.append({'simulation_id': scope.get('simulation_id'), 'escenario': scope.get('scenario'),
                     'lote': scope.get('batch_id'), 'version_modelo': scope.get('model_version'),
                     'run_id': scope.get('run_id'), 'alert_id': alert.get('alert_id'),
                     'metrica': alert.get('metric'), 'feature': alert.get('feature', ''),
                     'valor': alert.get('value'), 'umbral': alert.get('threshold'),
                     'severidad': alert.get('severity'), 'receptor': alert.get('receiver'),
                     'accion': alert.get('action'), 'estado': alert.get('status', 'active'),
                     'ventana': alert.get('window')})
    return rows


def export_alerts_store(store, directory):
    import pandas as pd

    rows = []
    for path in sorted(Path(store).glob('monitoring_*.json')):
        match = re.fullmatch(r'monitoring_(clean|drift)_([1-8])', path.stem)
        if not match:
            continue
        report = json.loads(path.read_text(encoding='utf-8'))
        scope = report.get('context') or {'scenario': match[1], 'batch_id': int(match[2])}
        rows += alert_rows(report, scope)
    write(pd.DataFrame(rows, columns=ALERT_COLUMNS), directory, 'alertas.csv')


def export_snowflake(simulation_id, directory):
    import pandas as pd
    from kestra_ingestion.connection import connect, operations_namespace

    ns = operations_namespace()

    def query(cursor, sql, params):
        cursor.execute(sql, params)
        columns = [c[0] for c in cursor.description]
        return pd.DataFrame(cursor.fetchall(), columns=columns)

    with connect() as connection, connection.cursor() as cursor:
        # Trazabilidad completa por predicción: lote, escenario, versión, run y timestamps.
        predictions = query(cursor, f'''SELECT * FROM {ns}.AUDITORIA_CLASIFICACIONES
            WHERE SIMULATION_ID=%s ORDER BY SCENARIO, BATCH_ID, TIMESTAMP_UTC, ID_PREDICCION''', (simulation_id,))
        monitoring = query(cursor, f'''SELECT SIMULATION_ID, SCENARIO, BATCH_ID, MODEL_VERSION, RUN_ID, UPDATED_AT,
            REPORT:rows::int ROWS_MONITOREADAS, REPORT:support_sufficient::boolean SOPORTE_SUFICIENTE,
            REPORT:diagnosis::string DIAGNOSTICO, REPORT:action::string ACCION,
            ARRAY_SIZE(REPORT:alerts) ALERTAS_ACTIVAS, REPORT:positive_decision_rate::float TASA_DECISION_POSITIVA,
            REPORT:latency_p95_ms::float LATENCIA_P95_MS, REPORT:mature_performance MATURE_PERFORMANCE
            FROM {ns}.MONITOREO WHERE SIMULATION_ID=%s ORDER BY SCENARIO, BATCH_ID''', (simulation_id,))
        reports = query(cursor, f'''SELECT SCENARIO, BATCH_ID, MODEL_VERSION, RUN_ID, REPORT
            FROM {ns}.MONITOREO WHERE SIMULATION_ID=%s ORDER BY SCENARIO, BATCH_ID''', (simulation_id,))
    rows = []
    for record in reports.itertuples(index=False):
        report = json.loads(record.REPORT) if isinstance(record.REPORT, str) else record.REPORT
        rows += alert_rows(report, {'simulation_id': simulation_id, 'scenario': record.SCENARIO,
                                    'batch_id': record.BATCH_ID, 'model_version': record.MODEL_VERSION,
                                    'run_id': record.RUN_ID})
    write(predictions, directory, 'predicciones.csv')
    write(monitoring, directory, 'monitoreo.csv')
    write(pd.DataFrame(rows, columns=ALERT_COLUMNS), directory, 'alertas.csv')


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--output-dir', type=Path, default=DOCS)
    commands = parser.add_subparsers(dest='command', required=True)
    mlflow_cmd = commands.add_parser('mlflow', help='corridas.csv y reentrenamientos.csv')
    mlflow_cmd.add_argument('--experiment', default=os.getenv('MLFLOW_EXPERIMENTO', EXPERIMENT))
    snow = commands.add_parser('snowflake', help='predicciones.csv, monitoreo.csv y alertas.csv')
    snow.add_argument('--simulation-id', required=True)
    store = commands.add_parser('alertas-store', help='alertas.csv desde monitoring_*.json')
    store.add_argument('--store', type=Path, required=True)
    args = parser.parse_args(argv)
    args.output_dir.mkdir(parents=True, exist_ok=True)
    if args.command == 'mlflow':
        export_mlflow(args.output_dir, args.experiment)
    elif args.command == 'snowflake':
        export_snowflake(args.simulation_id, args.output_dir)
    else:
        export_alerts_store(args.store, args.output_dir)


if __name__ == '__main__':
    sys.exit(main())
