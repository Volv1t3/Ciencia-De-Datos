"""Record a separate fixture-validation run; never overwrite champion training metrics."""
import argparse
import hashlib
import json
from pathlib import Path
import mlflow

ROOT = Path(__file__).resolve().parents[4]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--tracking-uri', required=True)
    args = parser.parse_args()
    path = ROOT / 'tests/fixtures/labeled_reference.json'
    reference = json.loads(path.read_text())
    fixture = ROOT / 'tests/fixtures/labeled_histories.parquet'
    if hashlib.sha256(fixture.read_bytes()).hexdigest() != reference['dataset_sha256']:
        raise ValueError('Dataset hash mismatch')
    mlflow.set_tracking_uri(args.tracking_uri)
    mlflow.set_experiment('ssd-failure-mc1-fixtures')
    with mlflow.start_run(run_name='champion-v5-fixed-labeled-fixture') as run:
        mlflow.set_tags({'fase': 'validacion_fixture', 'source_run_id': reference['source_run_id'],
                         'scope': reference['scope']})
        mlflow.log_params({key: reference[key] for key in
                          ['dataset_sha256', 'sql_sha256', 'model_version', 'rows', 'ssd_count', 'events']})
        mlflow.log_metric('fixture_pr_auc_evento', reference['value'])
        mlflow.log_artifact(str(path))
        mlflow.log_artifact(str(ROOT / 'tests/fixtures/labeled_extraction.sql'))
        reference['validation_run_id'] = run.info.run_id
        reference['validation_experiment'] = 'ssd-failure-mc1-fixtures'
        reference['mlflow_metric'] = 'fixture_pr_auc_evento'
    path.write_text(json.dumps(reference, indent=2) + '\n')
    print('Fixture metric recorded; validation run:', reference['validation_run_id'])


if __name__ == '__main__':
    main()
